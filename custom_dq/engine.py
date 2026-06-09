import pandas as pd
import json
from datetime import datetime


class DQEngine:
    """
    A custom Data Quality engine built from scratch.

    How it works:
      1. You register rules - each rule is a function that takes a DataFrame
      2. You call run() with your data
      3. The engine runs every rule and collects pass/fail results
      4. You get back a full report - same idea as GX but fully under your control

    Why build this when GX exists?
      - GX can't do cross-column checks (e.g. total = quantity x price)
      - No third-party dependency risk
      - You control exactly how it runs inside your pipeline
      - You can add any rule your business needs
    """

    def __init__(self, name):
        self.name    = name
        self.rules   = []
        self.results = []

    def register(self, rule_name, rule_fn, column=None, severity="CRITICAL"):
        """
        Registers a rule with the engine.

        rule_name : human readable name for the rule
        rule_fn   : the function that checks the data - must return True/False
        column    : which column this rule checks (None = whole table check)
        severity  : CRITICAL = pipeline stops | WARNING = pipeline continues with alert
        """
        self.rules.append({
            "name":     rule_name,
            "fn":       rule_fn,
            "column":   column if column else "TABLE",
            "severity": severity
        })

    def run(self, df):
        """
        Runs all registered rules against the DataFrame.
        Collects results and prints a report.
        """
        self.results = []
        passed = 0
        failed = 0

        print("=" * 60)
        print(f"  CUSTOM DQ ENGINE — {self.name}")
        print("=" * 60)
        print(f"\nData shape: {df.shape[0]} rows x {df.shape[1]} columns")
        print(f"Running {len(self.rules)} rules...\n")
        print(f"{'RESULT':<8} {'SEVERITY':<10} {'COLUMN':<20} RULE")
        print("-" * 70)

        for rule in self.rules:
            try:
                # Core of the engine - just call the function
                # The function returns True (pass) or False (fail)
                success = bool(rule["fn"](df))
                icon    = "PASS" if success else "FAIL"

                print(f"{icon:<8} {rule['severity']:<10} {rule['column']:<20} {rule['name']}")

                if success:
                    passed += 1
                else:
                    failed += 1

                self.results.append({
                    "rule":     rule["name"],
                    "column":   rule["column"],
                    "severity": rule["severity"],
                    "passed":   success,
                    "error":    None
                })

            except Exception as e:
                # If a rule crashes, catch it here
                # This protects the rest of the pipeline from one bad rule
                print(f"{'ERROR':<8} {rule['severity']:<10} {rule['column']:<20} {rule['name']} — {str(e)}")
                failed += 1
                self.results.append({
                    "rule":     rule["name"],
                    "column":   rule["column"],
                    "severity": rule["severity"],
                    "passed":   False,
                    "error":    str(e)
                })

        print("-" * 70)
        print(f"\nPASSED: {passed}  |  FAILED: {failed}  |  TOTAL: {len(self.rules)}")

        # Only CRITICAL failures stop the pipeline
        # WARNING failures raise alerts but let the pipeline continue
        critical_failures = [
            r for r in self.results
            if not r["passed"] and r["severity"] == "CRITICAL"
        ]

        if not critical_failures:
            print("\nRESULT: ALL CRITICAL CHECKS PASSED - pipeline can proceed")
        else:
            print(f"\nRESULT: {len(critical_failures)} CRITICAL FAILURES - pipeline should stop")

        return {
            "engine":            self.name,
            "run_time":          datetime.now().isoformat(),
            "total_rules":       len(self.rules),
            "passed":            passed,
            "failed":            failed,
            "critical_failures": len(critical_failures),
            "can_proceed":       len(critical_failures) == 0,
            "results":           self.results
        }

    def save_results(self, report, path="reports/custom_dq_results.json"):
        """Saves the report to JSON for the dashboard and alerting"""
        with open(path, "w") as f:
            json.dump(report, f, indent=2)
        print(f"\nResults saved to: {path}")