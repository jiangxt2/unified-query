1. Create an empty Doris database. Export `DORIS_HOST`, `DORIS_PORT` (usually `9030`), `DORIS_DATABASE`, `DORIS_USERNAME`, and `DORIS_PASSWORD`.
2. Download {download}`schema.sql </examples/doris/schema.sql>` to your example directory and load it once. The MySQL-compatible client prompts for the password.

```bash
mysql --host="$DORIS_HOST" --port="$DORIS_PORT" \
  --user="$DORIS_USERNAME" --password "$DORIS_DATABASE" < schema.sql
```

The setup account needs permission to create and populate the table. The example uses one replica and one bucket.
