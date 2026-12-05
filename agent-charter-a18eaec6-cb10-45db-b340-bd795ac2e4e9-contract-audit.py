import ast
import collections
import json
import pathlib
import re
import sys

root = pathlib.Path.cwd()
architecture_path = next((root / 'docs/design').glob('*DFC*.md'))
architecture = architecture_path.read_text(encoding='utf-8')
policy = ast.parse((root.parent / 'DCG/dcg/jx/policy.py').read_text(encoding='utf-8'))
sets = {}
for node in policy.body:
    if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id in {'ROW_FUNCS', 'HIGHER_ORDER', 'NONDETERMINISTIC'}:
                sets[target.id] = set(ast.literal_eval(node.value.args[0]))
source = set.union(*sets.values())
classification = architecture.split('#### E.1.1 ', 1)[1].split('\n#### ', 1)[0]
classified = []
for line in classification.splitlines():
    if line.startswith('|'):
        classified.extend(re.findall(r'\$[A-Za-z][A-Za-z0-9_]*', line))
counts = collections.Counter(classified)
sql_files = sorted((root / 'dfc/store/migrations').glob('*.sql'))
created = []
for path in sql_files:
    created.extend(re.findall(r'^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-zA-Z_][a-zA-Z_0-9]*)(?=\s*(?:\(|PARTITION\s+OF\b))', path.read_text(encoding='utf-8'), re.I | re.M))
section = architecture.split('#### A.1.R ', 1)[1].split('#### A.1.R.1 ', 1)[0]
objects = re.findall(r'^\| `([^`]+)` \|', section, re.M)
expected = set(created) | {'dfc_schema_version', 'dfc_role_module', 'dfc_asset_classification', 'dfc_dcg_function_version'}
errors = []
if len(source) != 64 or set(classified) != source or any(n != 1 for n in counts.values()):
    errors.append({'dcg_missing': sorted(source - set(classified)), 'dcg_extra': sorted(set(classified) - source), 'duplicates': sorted(k for k, v in counts.items() if v != 1)})
if set(objects) != expected or len(objects) != len(set(objects)):
    errors.append({'table_missing': sorted(expected - set(objects)), 'table_extra': sorted(set(objects) - expected), 'duplicate_rows': len(objects) - len(set(objects))})
map_path = root / 'docs/impl/acceptance-map.json'
acceptance_map = json.loads(map_path.read_text(encoding='utf-8'))
design_path = root / acceptance_map['design_source']
design_ids = [line.split('|')[1].strip() for line in design_path.read_text(encoding='utf-8').splitlines() if line.startswith(('| C-', '| W-'))]
map_ids = [item['id'] for item in acceptance_map['items']]
if set(design_ids) != set(map_ids) or len(design_ids) != len(set(design_ids)) or len(map_ids) != len(set(map_ids)):
    errors.append({'acceptance_missing': sorted(set(design_ids) - set(map_ids)), 'acceptance_extra': sorted(set(map_ids) - set(design_ids)), 'design_duplicates': len(design_ids) - len(set(design_ids)), 'map_duplicates': len(map_ids) - len(set(map_ids))})
if any(item['status'] != 'UNRUN' for item in acceptance_map['items']) or acceptance_map['summary'] != {'total': len(map_ids), 'pass': 0, 'fail': 0, 'unrun': len(map_ids)}:
    errors.append({'acceptance_status_or_summary': 'not all UNRUN or incorrect totals'})
print(json.dumps({'acceptance_design_ids': len(design_ids), 'acceptance_map_ids': len(map_ids), 'acceptance_exact_set': set(design_ids) == set(map_ids)}, ensure_ascii=True))
print(json.dumps({'source_sets': {k: len(v) for k, v in sets.items()}, 'source_unique': len(source), 'classified_entries': len(classified), 'sql_files': len(sql_files), 'create_statements': len(created), 'historical_names': len(set(created)), 'decision_rows': len(objects), 'expected_names': len(expected), 'acceptance_map_json_valid': isinstance(acceptance_map, (dict, list)), 'errors': errors, 'limits': 'Static identity/set checks only; not executable DDL, initialization, runtime or user acceptance.'}, ensure_ascii=True))
sys.exit(bool(errors))
