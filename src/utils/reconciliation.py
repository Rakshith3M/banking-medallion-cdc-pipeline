def log_reconciliation_report(bronze_metrics: dict, silver_metrics: dict):
    print("\n" + "=" * 60)
    print(f"RECONCILIATION AUDIT REPORT | BATCH: {bronze_metrics['batch_date']}")
    print("=" * 60)

    landing = bronze_metrics["landing_count"]
    valid = bronze_metrics["bronze_valid_count"]
    quarantine = bronze_metrics["quarantine_count"]

    assert landing == (valid + quarantine), (
        f"RECONCILIATION FAILED! Landing ({landing}) != Valid ({valid}) + Quarantine ({quarantine})"
    )

    print(f"[PASS] Landing ({landing}) == Bronze Valid ({valid}) + Quarantine ({quarantine})")
    print(f"[INFO] Silver Staged (After Dedup) : {silver_metrics['dedup_staged_count']}")
    print(f"[INFO] Silver Rows Inserted        : {silver_metrics['inserted']}")
    print(f"[INFO] Silver Rows Updated (CDC)   : {silver_metrics['updated']}")
    print(f"[INFO] Total Silver Table Count    : {silver_metrics['total_silver_count']}")
    print("=" * 60 + "\n")
