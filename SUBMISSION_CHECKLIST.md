# Submission Checklist

- [ ] Data profiling for all six source files
- [ ] Written data-quality/business rules
- [ ] Raw data preserved unchanged
- [ ] Valid and rejected outputs with rejection reasons
- [ ] Deduplicated dimensions with documented survivorship logic
- [ ] Correct joins with grain documented
- [ ] No double-counting in sales, payments or refunds
- [ ] PySpark ETL runs reproducibly
- [ ] S3 raw/processed/rejected layout documented
- [ ] Glue Catalog tables available
- [ ] Athena queries validated
- [ ] CloudWatch logs inspected
- [ ] Power BI dashboard completed
- [ ] Architecture diagram included
- [ ] README, assumptions, tests and sample outputs included
- [ ] Repository checked for credentials/secrets before publishing
