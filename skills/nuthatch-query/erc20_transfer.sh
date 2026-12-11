#!/usr/bin/env bash
# Make sure an ABI file declares the standard ERC-20 Transfer(address indexed,address indexed,uint256).
#   erc20_transfer.sh <abi.json>
# Some tokens (LINK) resolve to an ABI with only an overload such as Transfer(address,address,uint256,bytes), and
# events=["Transfer"] would then bind to it and miss nearly every transfer. With two overloads nuthatch names the tables
# transfer_ddf2 / transfer_e192, so the skill's table name and views would break: this keeps the standard entry as the
# only Transfer (the ERC-677 overload is emitted next to the ERC-20 one, so no transfer is lost).
# stdout: "ok" (already there, moved first if needed) | "injected" | "unfixable: <why>" (exit 3, file untouched).
set -euo pipefail
f=${1:?abi.json}
[ -f "$f" ] || { echo "unfixable: no ABI file at $f"; exit 3; }
jq -e 'type=="array"' "$f" >/dev/null 2>&1 || { echo "unfixable: ABI is not a JSON array (cannot inject)"; exit 3; }
out=$(jq '
  def std: .type=="event" and .name=="Transfer" and ((.inputs|map([.type,(.indexed//false)])) == [["address",true],["address",true],["uint256",false]]);
  def entry: {type:"event",name:"Transfer",anonymous:false,inputs:[
    {name:"from",type:"address",indexed:true,internalType:"address"},
    {name:"to",type:"address",indexed:true,internalType:"address"},
    {name:"value",type:"uint256",indexed:false,internalType:"uint256"}]};
  if any(.[]; std) then {s:"ok", abi:([.[]|select(std)][0:1] + [.[]|select(.name!="Transfer" or .type!="event")])}
  else {s:"injected", abi:([entry] + [.[]|select(.name!="Transfer" or .type!="event")])} end' "$f")
jq '.abi' <<<"$out" > "$f.tmp" && mv "$f.tmp" "$f"
jq -r '.s' <<<"$out"
