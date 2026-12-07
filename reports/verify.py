import pandas as pd
from signalfuse.data_loader import load_sample_data
from signalfuse.cleaning import clean_dataframe, get_time_features
from signalfuse.mapreduce import run_all_jobs
from signalfuse.validation import validate_mapreduce_results

raw = load_sample_data()
clean, q = clean_dataframe(raw)
clean = get_time_features(clean)
print("Records:", q["original_records"], "->", q["valid_records"], "valid | Quality:", str(q["quality_score"]) + "%")

records = clean.to_dict("records")
jobs = run_all_jobs(records)
val = validate_mapreduce_results(clean, jobs)

print("MapReduce Validation:", val["overall"])
for k in ["by_location","by_category","location_category"]:
    v = val[k]
    print(" ", k, ":", v["status"], "(expected_keys=", v["expected_keys"], "mr_keys=", v["mr_keys"], "max_diff=", v["max_diff"], ")")

print("Job outputs:")
for jk, jv in jobs.items():
    print(" ", jv["job_name"][:45], "->", jv["output_keys"], "keys,", round(jv["timing"]["total_seconds"]*1000,1), "ms")
