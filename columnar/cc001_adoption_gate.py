"""Fixture-only execution ledger: deduplicate inherited imported test classes."""
import json
import sys
import unittest
from pathlib import Path

INHERITED = ['test_bounded_way_index','test_physical_partition','test_national_node_index',
             'test_national_topology','test_ons_boundary_source','test_memory_adoption',
             'test_indexed_ownership','test_lab']

def flatten(suite):
    for entry in suite:
        if isinstance(entry, unittest.TestSuite):
            yield from flatten(entry)
        else:
            yield entry

class Ledger(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = {}
    def addSuccess(self, test):
        super().addSuccess(test)
        self.records[test.id()] = 'pass'
    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.records[test.id()] = 'fail'
    def addError(self, test, err):
        super().addError(test, err)
        self.records[test.id()] = 'error'
    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.records[test.id()] = 'skip'
    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:
            self.records[test.id()] = 'subtest failure'
    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self.records[test.id()] = 'expected failure'
    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self.records[test.id()] = 'unexpected success'

def collect(modules):
    out = {}
    for module in modules:
        for test in flatten(unittest.defaultTestLoader.loadTestsFromName(module)):
            out.setdefault(test.id(), test)
    return out

def main():
    import duckdb, pyarrow
    assert sys.version_info[:2] == (3, 12)
    assert duckdb.__version__ == '1.3.2' and pyarrow.__version__ == '20.0.0'
    inherited = collect(INHERITED)
    adopted = collect([p.stem for p in sorted(Path(__file__).parent.glob('test_c10_*.py'))]
                      + ['test_actual_checkpoint','test_bounded_owner_audit'])
    unique = {**inherited, **adopted}
    result = unittest.TextTestRunner(verbosity=2, resultclass=Ledger).run(unittest.TestSuite(unique.values()))
    receipt = {'inherited_count':len(inherited),'adopted_count':len(adopted),
               'unique_count':len(unique),'executed':result.testsRun,
               'inherited':{k:result.records.get(k,'unreported') for k in inherited},
               'adopted':{k:result.records.get(k,'unreported') for k in adopted},
               'failures':[(t.id(),s) for t,s in result.failures],
               'errors':[(t.id(),s) for t,s in result.errors],
               'skipped':[(t.id(),s) for t,s in result.skipped]}
    Path(sys.argv[1]).write_text(json.dumps(receipt,indent=2)+'\n')
    print(json.dumps({k:receipt[k] for k in ('inherited_count','adopted_count','unique_count','executed')}))
    if (len(inherited)!=54 or not result.wasSuccessful() or result.skipped
            or any(result.records.get(k)!='pass' for k in unique)):
        raise SystemExit(1)

if __name__ == '__main__':
    main()
