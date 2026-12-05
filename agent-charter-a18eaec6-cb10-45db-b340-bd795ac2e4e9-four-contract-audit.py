import json
import pathlib
import re

root = pathlib.Path(__file__).resolve().parent
names = ['docs/design/' + n + '.md' for n in ['接口契约', '数织云DFC架构设计', '部署与运维', '可观测性', '测试与验收']]
names.append('docs/impl/文档与实现差异.md')
texts = {n: (root / n).read_text(encoding='utf-8') for n in names}
errors = []
links = 0
for name, text in texts.items():
    if text.count('```') % 2:
        errors.append(name + ': fence parity')
    if '\ufffd' in text or re.search(r'^(?:<<<<<<<|=======|>>>>>>>)', text, re.M):
        errors.append(name + ': encoding/conflict marker')
    for target in re.findall(r'\]\(([^)]+)\)', text):
        target = target.strip().strip('<>')
        if re.match(r'^(?:https?://|mailto:|#)', target):
            continue
        path = target.split('#', 1)[0]
        if path:
            links += 1
            if not (root / name).parent.joinpath(path).exists():
                errors.append(name + ': missing target ' + path)
api, arch, deploy, obs, tests, tracker = [texts[n] for n in names]
expected_directions = {'datasource','model','operator','lineage','resource','flow','execution_log','runtime_monitor'}
workspace = arch.split('CREATE TABLE dfc_workspace (', 1)[1].split(');', 1)[0]
actual = set(re.findall(r"'([^']+)'", re.search(r'direction IN \(([^)]+)\)', workspace).group(1)))
if actual != expected_directions:
    errors.append('workspace direction set mismatch')
reasons = {'ok','python_missing','python_version','dependency_missing','dependency_version','script_missing','hash_mismatch','timeout','invalid_result','not_reported'}
preflight = deploy.split('preflight stdout', 1)[1].split('\n', 1)[0]
actual_reasons = set(re.search(r'`reason_code` 闭集统一为 `([^`]+)`', preflight).group(1).split('|'))
if actual_reasons != reasons:
    errors.append('preflight reason set mismatch')
for name in names[:4]:
    for old in ['python_too_old','dependency_incompatible','artifact_invalid','check_failed']:
        if old in texts[name]:
            errors.append(name + ': obsolete reason ' + old)
for token in ['contract_hash', 'RFC 8785', 'node_health', 'heartbeat_recovered', 'monitoring_ended']:
    if token not in api:
        errors.append('API missing ' + token)
if 'uq_alert_node_offline_active' not in arch or "WHERE type='node.offline' AND condition_state='active'" not in arch:
    errors.append('natural health unique active index missing')
if 'P1 必须修复' not in tracker or 'DROP SCHEMA public CASCADE' not in tracker:
    errors.append('P1 rebuild gap missing')
mapping = json.loads((root / 'docs/impl/acceptance-map.json').read_text(encoding='utf-8'))
ids = re.findall(r'^\|\s*((?:C|W)-[A-Z0-9_-]+)\s*\|', tests, re.M)
map_ids = [item['id'] for item in mapping['items']]
if len(ids) != len(set(ids)) or len(map_ids) != len(set(map_ids)) or set(ids) != set(map_ids):
    errors.append('acceptance ID mismatch or duplicate')
if len(ids) != 135 or any(item['status'] != 'UNRUN' for item in mapping['items']):
    errors.append('acceptance count/status mismatch')
if mapping['summary'] != {'total':135,'pass':0,'fail':0,'unrun':135}:
    errors.append('acceptance summary mismatch')
print(json.dumps({'markdown_files':len(names),'local_file_targets':links,'directions':len(actual),'preflight_reasons':len(actual_reasons),'design_ids':len(ids),'map_ids':len(map_ids),'all_map_unrun':all(i['status']=='UNRUN' for i in mapping['items']),'errors':errors}, ensure_ascii=True))
raise SystemExit(bool(errors))
