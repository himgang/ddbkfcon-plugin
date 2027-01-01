#!/usr/bin/env python3
"""Integration tests of the real package/verify policy and distributable JARs."""
import os
import hashlib
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import uuid
import zipfile
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[1]
MVN = os.environ.get('MVN', 'mvn')
VERSION = re.search(r'<artifactId>ddbkfcon-parent</artifactId><version>([^<]+)', (ROOT / 'pom.xml').read_text())[1]
HEADER = '<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>'
GROUP = 'org.example.licensefixture.' + uuid.uuid4().hex

def run(args):
    return subprocess.run([MVN, '-B', *args], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

def dependency(name, scope='compile'):
    return f'<dependency><groupId>{GROUP}</groupId><artifactId>{name}</artifactId><version>1</version><scope>{scope}</scope></dependency>'

with tempfile.TemporaryDirectory(prefix='license-policy-', dir=os.environ.get('TMPDIR')) as temporary:
    work = Path(temporary)
    repo = work / 'repository'
    cache = Path.home() / '.m2/repository' / GROUP.replace('.', '/')
    try:
        fixtures = {
            'allowed': (['MIT License'], ''),
            'forbidden': (['GNU General Public License, version 3'], ''),
            'unknown': (['Unrecognized License'], ''),
            'missing': ([], ''),
            'mixed': (['MIT License', 'GNU General Public License, version 3'], ''),
            'transitive-allowed': (['MIT License'], dependency('allowed', 'runtime')),
            'transitive-forbidden': (['MIT License'], dependency('forbidden', 'runtime')),
        }
        for name, (licenses, deps) in fixtures.items():
            artifact = repo / GROUP.replace('.', '/') / name / '1'
            artifact.mkdir(parents=True)
            license_xml = '<licenses>' + ''.join(f'<license><name>{escape(x)}</name></license>' for x in licenses) + '</licenses>' if licenses else ''
            (artifact / f'{name}-1.pom').write_text(HEADER + f'<groupId>{GROUP}</groupId><artifactId>{name}</artifactId><version>1</version>{license_xml}<dependencies>{deps}</dependencies></project>')
            with zipfile.ZipFile(artifact / f'{name}-1.jar', 'w') as archive:
                archive.writestr('fixture.txt', name)
        cases = [('allowed', 'allowed', 'compile', True, ''), ('forbidden', 'forbidden', 'compile', False, 'forbidden or unknown license'), ('unknown', 'unknown', 'compile', False, 'forbidden or unknown license'), ('missing', 'missing', 'compile', False, 'missing license'), ('mixed', 'mixed', 'compile', False, 'GNU General Public License'), ('transitive-allowed', 'transitive-allowed', 'runtime', True, ''), ('transitive-forbidden', 'transitive-forbidden', 'runtime', False, 'GNU General Public License'), ('provided-transitive-forbidden', 'transitive-forbidden', 'provided', False, 'GNU General Public License')]
        for name, artifact, scope, allowed, marker in cases:
            fixture = work / name
            fixture.mkdir()
            (fixture / 'pom.xml').write_text(HEADER + f'''<parent><groupId>io.github.himgang</groupId><artifactId>ddbkfcon-parent</artifactId><version>{VERSION}</version><relativePath>{os.path.relpath(ROOT / 'pom.xml', fixture)}</relativePath></parent><artifactId>policy-{name}</artifactId><repositories><repository><id>fixtures</id><url>{repo.as_uri()}</url></repository></repositories><dependencies>{dependency(artifact, scope)}</dependencies></project>''')
            for phase in ('package', 'verify'):
                result = run(['-f', str(fixture / 'pom.xml'), f'-Dlicense.policy.root={ROOT}', 'clean', phase])
                if (result.returncode == 0) != allowed or marker not in result.stdout:
                    raise SystemExit(f'{name}/{phase} failed: exit={result.returncode}, expected {marker!r}\n{result.stdout}')
                jar = fixture / 'target' / f'policy-{name}-{VERSION}.jar'
                if not allowed and jar.exists():
                    raise SystemExit(f'{name}/{phase}: denied build left a JAR')
                print(f'{name}/{phase}: {"allowed" if allowed else "denied"}', flush=True)
        result = run(['-f', str(ROOT / 'pom.xml'), 'clean', 'verify'])
        if result.returncode:
            raise SystemExit('Project build failed:\n' + result.stdout)
        for module in ('ddbkfcon-kcl-connect', 'ddbkfcon-connector'):
            jar = ROOT / module / 'target' / f'{module}-{VERSION}.jar'
            with zipfile.ZipFile(jar) as archive:
                for filename in ('LICENSE', 'NOTICE'):
                    assert archive.read('META-INF/' + filename) == (ROOT / filename).read_bytes(), (jar, filename)
                assert not any(name.endswith('.jar') for name in archive.namelist()), jar
            assert (ROOT / module / 'target/generated-sources/license/THIRD-PARTY.txt').is_file()
            print(f'{module}: LICENSE, NOTICE, no nested JAR, inventory verified', flush=True)
        jars = [ROOT / m / 'target' / f'{m}-{VERSION}.jar' for m in ('ddbkfcon-kcl-connect', 'ddbkfcon-connector')]
        hashes = [hashlib.sha256(p.read_bytes()).hexdigest() for p in jars]
        result = run(['-f', str(ROOT / 'pom.xml'), 'clean', 'package'])
        if result.returncode:
            raise SystemExit('Reproducibility build failed:\n' + result.stdout)
        assert hashes == [hashlib.sha256(p.read_bytes()).hexdigest() for p in jars], 'JARs are not reproducible'
        print('clean builds: JAR hashes match', flush=True)

        scratch = work / 'reactor'
        shutil.copytree(ROOT, scratch, ignore=shutil.ignore_patterns('.git', 'target', '.hermes', '__pycache__'))
        # Use a unique reactor group so no previously installed project can mask a failure.
        group = 'org.example.reactorfixture.' + uuid.uuid4().hex
        for pom in scratch.rglob('pom.xml'):
            pom.write_text(pom.read_text().replace('io.github.himgang', group))
        pom = scratch / 'ddbkfcon-connector/pom.xml'
        pom.write_text(pom.read_text().replace('<dependencies>', '<dependencies><dependency><groupId>' + group + '</groupId><artifactId>ddbkfcon-kcl-connect</artifactId><version>' + VERSION + '</version></dependency>'))
        result = run(['-f', str(scratch / 'pom.xml'), 'clean', 'package'])
        if result.returncode:
            raise SystemExit('Scratch reactor build failed:\n' + result.stdout)
        assert not (Path.home() / '.m2/repository' / group.replace('.', '/')).exists()
        print('scratch reactor dependency: clean package without local install verified', flush=True)
    finally:
        shutil.rmtree(cache, ignore_errors=True)
