from pathlib import Path
import subprocess
import sys
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts' / 'smoke-local.py'


class ValidationTest(unittest.TestCase):
    def test_optimized_python_still_rejects_invalid_records(self):
        code = '''
import copy, importlib.util, sys
spec = importlib.util.spec_from_file_location("smoke", sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
k = {"id": {"S": "1"}}; a = {**k, "v": {"S": "a"}}; b = {**k, "v": {"S": "b"}}
r = [{"eventName": e, "dynamodb": {"Keys": k, "OldImage": o, "NewImage": n}} for e, o, n in [("INSERT", None, a), ("MODIFY", a, b), ("REMOVE", b, None)]]
m.validate_records(r, k, a, b)
for mutation in ("count", "event", "keys", "old", "new"):
    x = copy.deepcopy(r)
    if mutation == "count": x.pop()
    elif mutation == "event": x[0]["eventName"] = "MODIFY"
    elif mutation == "keys": x[0]["dynamodb"]["Keys"] = {}
    elif mutation == "old": x[1]["dynamodb"]["OldImage"] = {}
    else: x[1]["dynamodb"]["NewImage"] = {}
    try: m.validate_records(x, k, a, b)
    except ValueError: continue
    raise RuntimeError("validation accepted " + mutation)
'''
        result = subprocess.run([sys.executable, '-O', '-c', code, str(SCRIPT)],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
