"""Writes the query and view files for each setup from queries.template.sql.

Usage: python3 -I gen_queries.py   (run in this directory)
"""

FIELDS = {
    # JSON text, read with JSON_VALUE. Works on every version.
    "string": {
        "collection": "JSON_VALUE(j, '$.commit.collection')",
        "kind": "JSON_VALUE(j, '$.kind')",
        "operation": "JSON_VALUE(j, '$.commit.operation')",
        "did": "JSON_VALUE(j, '$.did')",
        "time_us": "CAST(JSON_VALUE(j, '$.time_us') AS BIGINT)",
    },
    # VARIANT read with CAST. Needs Flink 2.4 or later.
    "variant-cast": {
        "collection": "CAST(v['commit']['collection'] AS STRING)",
        "kind": "CAST(v['kind'] AS STRING)",
        "operation": "CAST(v['commit']['operation'] AS STRING)",
        "did": "CAST(v['did'] AS STRING)",
        "time_us": "CAST(v['time_us'] AS BIGINT)",
    },
    # VARIANT read back through JSON text, the only typed route on Flink 2.3.
    "variant-detour": {
        "collection": "JSON_VALUE(JSON_STRING(v['commit']['collection']), '$')",
        "kind": "JSON_VALUE(JSON_STRING(v['kind']), '$')",
        "operation": "JSON_VALUE(JSON_STRING(v['commit']['operation']), '$')",
        "did": "JSON_VALUE(JSON_STRING(v['did']), '$')",
        "time_us": "CAST(JSON_VALUE(JSON_STRING(v['time_us']), '$') AS BIGINT)",
    },
}

template = open("queries.template.sql", encoding="utf-8").read()
for name, fields in FIELDS.items():
    text = template
    for key, expr in fields.items():
        text = text.replace("{" + key + "}", expr)
    open(f"queries-{name}.sql", "w", encoding="utf-8").write(text)
open("view-string.sql", "w").write("CREATE TEMPORARY VIEW bluesky AS SELECT j FROM bluesky_raw")
open("view-variant.sql", "w").write("CREATE TEMPORARY VIEW bluesky AS SELECT PARSE_JSON(j) AS v FROM bluesky_raw")
print("wrote queries-{string,variant-cast,variant-detour}.sql and view-{string,variant}.sql")
