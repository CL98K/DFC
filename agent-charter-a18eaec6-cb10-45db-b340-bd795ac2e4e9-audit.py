import json
import pathlib
import re
import sys
from urllib.parse import unquote

FENCE = re.compile(r'^\s*(`{3,}|~{3,})')
CONFLICT = re.compile(r'^(<{7}|={7}|>{7})(\s|$)')
LINK = re.compile(r'\]\(([^)]+)\)')
ROW = re.compile(r'^\| W-')
assert FENCE.match('  ```python') and FENCE.match('~~~')
assert not FENCE.match('ordinary prose')
assert CONFLICT.match('<<<<<<< HEAD') and not CONFLICT.match('==== title')
assert LINK.findall('[x](local.md)') == ['local.md']
assert not LINK.findall('plain text')
assert ROW.match('| W-TEST | UNRUN |') and not ROW.match('| ID | status |')
assert chr(0xfffd) in 'bad' + chr(0xfffd)
root = pathlib.Path.cwd()
files = sorted(set((root / 'docs').rglob('*.md')) | set((root / 'deploy').rglob('*.md')) | set((root / 'web').glob('README.md')) | {root / (''.join(map(chr, [39033, 30446, 31616, 20171])) + '.md')})
errors = []
links = 0
for file in files:
    text = file.read_text(encoding='utf-8')
    fence = None
    for number, line in enumerate(text.splitlines(), 1):
        marker = FENCE.match(line)
        if marker:
            token = marker.group(1)
            if fence is None:
                fence = token
            elif token[0] == fence[0] and len(token) >= len(fence):
                fence = None
        if CONFLICT.match(line):
            errors.append([str(file.relative_to(root)), number, 'merge marker'])
        if chr(0xfffd) in line:
            errors.append([str(file.relative_to(root)), number, 'replacement character'])
    if fence:
        errors.append([str(file.relative_to(root)), 'unclosed fence'])
    for raw in LINK.findall(text):
        target = raw.strip().split()[0].strip('<>')
        if not target or target.startswith(('#', 'http:', 'https:', 'mailto:')):
            continue
        path = unquote(target.split('#', 1)[0])
        if not path:
            continue
        links += 1
        if not (file.parent / path).resolve().exists():
            errors.append([str(file.relative_to(root)), target, 'missing target'])
acceptance = (root / 'docs/design/\u6d4b\u8bd5\u4e0e\u9a8c\u6536.md').read_text(encoding='utf-8')
assert '## 16.' in acceptance and '## 17.' in acceptance
section16 = acceptance.split('## 16.', 1)[1].split('## 17.', 1)[0]
assert '## 18.' in acceptance
section17 = acceptance.split('## 17.', 1)[1].split('## 18.', 1)[0]
assert '## 19.' in acceptance
section18 = acceptance.split('## 18.', 1)[1].split('## 19.', 1)[0]
assert '## 20.' in acceptance
section19 = acceptance.split('## 19.', 1)[1].split('## 20.', 1)[0]
section20 = acceptance.split('## 20.', 1)[1]
rows16 = [line for line in section16.splitlines() if ROW.match(line)]
rows17 = [line for line in section17.splitlines() if ROW.match(line)]
rows18 = [line for line in section18.splitlines() if ROW.match(line)]
rows19 = [line for line in section19.splitlines() if ROW.match(line)]
rows20 = [line for line in section20.splitlines() if ROW.match(line)]
for section, rows, expected in [(16, rows16, 11), (17, rows17, 3), (18, rows18, 4), (19, rows19, 7), (20, rows20, 5)]:
    if len(rows) != expected or any('UNRUN' not in row for row in rows):
        errors.append(['acceptance section', section, 'expected UNRUN rows', expected, len(rows)])
print(json.dumps({'recognizer_selftests': 'passed', 'markdown_files': len(files), 'local_targets': links, 'section16_rows': len(rows16), 'section17_rows': len(rows17), 'section18_rows': len(rows18), 'section19_rows': len(rows19), 'section20_rows': len(rows20), 'new_rows_all_unrun': all('UNRUN' in row for row in rows16 + rows17 + rows18 + rows19 + rows20), 'errors': errors, 'limits': 'File targets/fences/markers only; not rendered anchors, runtime or acceptance.'}, ensure_ascii=True))
sys.exit(bool(errors))
