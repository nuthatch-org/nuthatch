#!/usr/bin/env bash
# Runs xdc-rpc-ua/nginx.conf under a real nginx against local TLS upstreams (#3221): it must refuse a
# self-signed impostor and a trusted chain for another name, and accept a trusted chain for XDC's.
#   test-xdc-shim-tls.sh <scratch-dir>
set -uo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
d=${1:?scratch dir}
mkdir -p "$d/tmp" && cd "$d" || exit 1
name=rpc.xinfin.network
fail=0

req() { openssl req -newkey rsa:2048 -nodes -subj "/CN=$1" -keyout "$2.key" -out "$2.csr" 2>/dev/null; }
sign() { openssl x509 -req -in "$1.csr" -CA "$2.pem" -CAkey "$2.key" -CAcreateserial -days 2 -extfile "$3" -out "$1.pem" 2>/dev/null; }
printf 'basicConstraints=critical,CA:TRUE\n' > ca.ext
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=test-root -keyout root.key -out root.pem 2>/dev/null
req test-intermediate int && sign int root ca.ext
for l in good:$name other:other.invalid; do
  printf 'subjectAltName=DNS:%s\n' "${l#*:}" > leaf.ext
  req "${l#*:}" "${l%:*}" && sign "${l%:*}" int leaf.ext && cat int.pem >> "${l%:*}.pem"
done
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=$name" -addext "subjectAltName=DNS:$name" \
  -keyout impostor.key -out impostor.pem 2>/dev/null

port=$((20000 + RANDOM % 20000))
stop() { [ -f "$d/$1.pid" ] && kill "$(cat "$d/$1.pid")" 2>/dev/null; rm -f "$d/$1.pid"; sleep 0.3; }
trap 'stop shim; stop up' EXIT
run() { nginx -c "$d/$1.conf" -p "$d" -e stderr 2>>"$d/$1.log" & sleep 0.7; }
for case in good:200 impostor:502 other:502; do
  cert=${case%:*} want=${case#*:}
  cat > up.conf <<EOC
daemon off; pid $d/up.pid; error_log stderr warn; events {}
http { access_log off; client_body_temp_path $d/tmp/b; proxy_temp_path $d/tmp/p; fastcgi_temp_path $d/tmp/f;
  uwsgi_temp_path $d/tmp/u; scgi_temp_path $d/tmp/s;
  server { listen 127.0.0.1:$port ssl; ssl_certificate $d/$cert.pem; ssl_certificate_key $d/$cert.key;
    location / { return 200 "upstream-$cert"; } } }
EOC
  # Only the paths, the ports and the trusted root differ from the shipped file.
  sed -e "s#/run/nuthatch-public-xdc/nginx.pid#$d/shim.pid#" -e "s#/run/nuthatch-public-xdc/tmp#$d/tmp#g" \
    -e "s#127.0.0.1:18550#127.0.0.1:$((port + 1))#" -e "s#proxy_pass https://$name;#proxy_pass https://127.0.0.1:$port;#" \
    -e "s#/etc/ssl/certs/ca-certificates.crt#$d/root.pem#" "$here/xdc-rpc-ua/nginx.conf" > shim.conf
  : > shim.log
  run up; run shim
  got=$(curl -s -o body -w '%{http_code}' -m 10 "http://127.0.0.1:$((port + 1))/")
  if [ "$got" = "$want" ]; then echo "ok   XDC shim, $cert upstream: $got"
  else echo "FAIL XDC shim, $cert upstream: got $got, want $want"; cat shim.log up.log; fail=1; fi
  grep -oE 'upstream SSL certificate[^,]*' shim.log | head -n 1 | sed 's/^/     nginx: /'
  stop shim; stop up
done
exit $fail
