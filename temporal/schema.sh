#!/bin/sh
# Creates Temporal's two databases, or brings them up to date. Safe to run again.
set -eu
for name in temporal temporal_visibility; do
  sql="temporal-sql-tool --plugin postgres12 --ep postgresql -u temporal -p 5432 --db $name"
  folder=$( [ "$name" = temporal ] && echo temporal || echo visibility )
  $sql create
  $sql setup-schema -v 0.0
  $sql update-schema -d "/etc/temporal/schema/postgresql/v12/$folder/versioned"
done
