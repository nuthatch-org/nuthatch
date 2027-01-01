#!/usr/bin/env python3
"""Offline query wrapper regression; all network, CLI and clock calls are fake."""
import os
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
# Keep fixtures for inspection; the wrapper deletes only its own disposable nest.
base = Path(tempfile.mkdtemp(prefix='usdc-retry-', dir=root))
bin_dir = base / 'bin'
bin_dir.mkdir()
def fake(name, body):
    p = bin_dir / name
    p.write_text('#!/usr/bin/env python3\n' + body)
    p.chmod(0o755)
fake('perl', '''import os
from pathlib import Path
p=Path(os.environ['NUTHATCH_SKILL_DIR'])/'clock'
n=int(p.read_text())+241000 if p.exists() else 0
p.write_text(str(n)); print(n)
''')
fake('curl', '''import os,sys,json
from pathlib import Path
args=' '.join(sys.argv)
b=Path(os.environ['NUTHATCH_SKILL_DIR'])
if 'eth_blockNumber' in args: print('{"result":"0x186a0"}')
elif 'eth_call' in args: print('{"result":"0x06"}')
else:
 blocks=int((b/'nest'/'blocks').read_text())
 print(json.dumps({'provenance':{'as_of':90000 if blocks==50400 else 100000},'rows':[{'n':7 if blocks==50400 else 1}]}))
''')
fake('nuthatch', '''import sys,json
from pathlib import Path
cmd=sys.argv[1]
if cmd=='init':
 assert not Path('rows').exists(), 'stale rows survived retry'
 Path('views').mkdir(); Path('abis').mkdir()
 Path('abis/token.json').write_text('[]')
 Path('nuthatch.toml').write_text('alias = "usdc"\\nabi = "abis/token.json"\\nstart_block = 1\\n')
elif cmd=='schema':
 Path('schema.json').write_text(json.dumps({'tables':[{'table':'usdc__transfer','event':'Transfer(address,address,uint256)','columns':[{'name':'value','sol_type':'uint256','indexed':False}]}]}))
elif cmd=='dev':
 blocks=sys.argv[sys.argv.index('--backfill')+1]
 Path('blocks').write_text(blocks)
 Path('rows').write_text('STALE_SEVEN_DAY_ROW' if blocks=='50400' else 'FRESH_ONE_DAY_ROW')
elif cmd=='sql': print(Path('rows').read_text())
elif cmd!='stop': sys.exit(1)
''')
env = dict(os.environ, PATH=str(bin_dir)+':'+os.environ['PATH'], NUTHATCH_SKILL_DIR=str(base), NUTHATCH_RPC='https://fixture.invalid')
script = root / 'skills/nuthatch-query/query.sh'
transcript=[]
def run(*args):
    r=subprocess.run(['bash', str(script), *args], env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    transcript.append('$ bash skills/nuthatch-query/query.sh '+ ' '.join(args)+'\n'+r.stdout+f'[exit {r.returncode}]\n')
    return r
r=run('prepare','USDC','7'); assert r.returncode==2 and 'incomplete' in r.stdout, r.stdout
assert (base/'nest/rows').read_text()=='STALE_SEVEN_DAY_ROW'
r=run('sql','SELECT * FROM usdc__transfer'); assert r.returncode==2 and 'STALE_SEVEN_DAY_ROW' not in r.stdout
r=run('prepare','USDC','1'); assert r.returncode==0, r.stdout
assert 'requested 1 days' in r.stdout and '7 days' not in r.stdout
assert 'FRESH_ONE_DAY_ROW' in r.stdout and 'STALE_SEVEN_DAY_ROW' not in r.stdout
r=run('sql','SELECT * FROM usdc__transfer'); assert r.returncode==0 and 'requested 1 days' in r.stdout
assert 'STALE_SEVEN_DAY_ROW' not in r.stdout
(root/'usdc-retry.md').write_text('# USDC retry regression\n\nOffline fake CLI, RPC and clock; no live chain claims. NUTHATCH_RPC points to a fake endpoint to exercise the seven-day timeout despite the public-RPC guard. Clock advances 241 seconds per call. Fixtures retained at '+str(base)+'.\n\nExact agent-visible transcript:\n\n```text\n'+''.join(transcript)+'```\n\nAssertions passed: partial rows existed, SQL refused them, retry init saw no old rows, and both retry and subsequent SQL reported one-day coverage.\n')
print('PASS: partial timeout, blocked SQL, fresh one-day retry, persistent coverage')
print('Fixture directory: '+str(base))
