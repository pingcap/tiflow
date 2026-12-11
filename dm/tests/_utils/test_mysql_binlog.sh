#!/bin/bash
# Unit checks for mysql_binlog without a running database.

set -euo pipefail

cur=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export PATH="$tmp:$cur:$PATH"
export MYSQL_BINLOG_TEST_LOG="$tmp/queries"

cat >"$tmp/mysql" <<'MYSQL'
#!/bin/bash
set -euo pipefail
[[ "$MYSQL_PWD" == 'test password' ]]
printf '%s\n' "$*" >>"$MYSQL_BINLOG_TEST_LOG"
sql=""
vertical=false
port=""
while [[ $# -gt 0 ]]; do
    case "$1" in
    -e) sql=$2; shift ;;
    --vertical) vertical=true ;;
    -P*) port=${1#-P} ;;
    esac
    shift
done
if [[ "$sql" == 'SELECT VERSION()' ]]; then
    if [[ "${FAIL_VERSION:-false}" == true ]]; then exit 17; fi
    if [[ "${MIXED_UPSTREAMS:-false}" == true ]]; then
        case "$port" in
        3306) echo 5.7.44 ;;
        3307) echo 8.4.13.1 ;;
        *) exit 98 ;;
        esac
    else
        printf '%s\n' "$FAKE_MYSQL_VERSION"
    fi
else
    if [[ "${FAIL_STATEMENT:-false}" == true ]]; then exit 23; fi
    case "$sql" in
    'RESET MASTER'|'RESET BINARY LOGS AND GTIDS') ;;
    'SHOW MASTER STATUS'|'SHOW BINARY LOG STATUS')
        if [[ "$vertical" == true ]]; then
            printf 'File: mysql-bin.000001\nPosition: 157\nExecuted_Gtid_Set: uuid:1-5\n'
        else
            printf 'File\tPosition\tBinlog_Do_DB\tBinlog_Ignore_DB\tExecuted_Gtid_Set\nmysql-bin.000001\t157\t\t\tuuid:1-5\n'
        fi
        ;;
    *) exit 99 ;;
    esac
fi
MYSQL
chmod +x "$tmp/mysql"

check_version() {
	local version=$1 reset_sql=$2 status_sql=$3
	export FAKE_MYSQL_VERSION=$version
	: >"$MYSQL_BINLOG_TEST_LOG"
	mysql_binlog reset db.example 3317 'test password'
	mysql_binlog status db.example 3317 'test password' --vertical >"$tmp/status"
	grep -Fx -- "-uroot -hdb.example -P3317 -e $reset_sql" "$MYSQL_BINLOG_TEST_LOG" >/dev/null
	grep -Fx -- "-uroot -hdb.example -P3317 --vertical -e $status_sql" "$MYSQL_BINLOG_TEST_LOG" >/dev/null
	[[ $(grep -c 'SELECT VERSION()' "$MYSQL_BINLOG_TEST_LOG") == 2 ]]
	grep -Fx 'File: mysql-bin.000001' "$tmp/status" >/dev/null
	echo "PASS: $version"
}

for version in 5.7.44 8.0.21 8.0.44 8.3.0 10.11.14-MariaDB 5.5.5-11.3.2-MariaDB; do
	check_version "$version" 'RESET MASTER' 'SHOW MASTER STATUS'
done
for version in 8.4.0 8.4.13.1 8.4.0-commercial 9.0.1; do
	check_version "$version" 'RESET BINARY LOGS AND GTIDS' 'SHOW BINARY LOG STATUS'
done

expect_failure() {
	local expected=$1
	shift
	local rc=0
	"$@" >"$tmp/out" 2>"$tmp/err" || rc=$?
	[[ $rc == "$expected" ]]
}

: >"$MYSQL_BINLOG_TEST_LOG"
expect_failure 17 env FAIL_VERSION=true mysql_binlog reset db.example 3317 'test password'
[[ $(wc -l <"$MYSQL_BINLOG_TEST_LOG") == 1 ]]
for version in '' unknown 8.invalid 8.4.bad; do
	: >"$MYSQL_BINLOG_TEST_LOG"
	expect_failure 2 env FAKE_MYSQL_VERSION="$version" mysql_binlog reset db.example 3317 'test password'
	[[ $(wc -l <"$MYSQL_BINLOG_TEST_LOG") == 1 ]]
	grep -q 'cannot determine upstream version' "$tmp/err"
done
: >"$MYSQL_BINLOG_TEST_LOG"
expect_failure 2 mysql_binlog unsupported db.example 3317 'test password'
[[ ! -s "$MYSQL_BINLOG_TEST_LOG" ]]
expect_failure 23 env FAIL_STATEMENT=true mysql_binlog reset db.example 3317 'test password'
[[ $(wc -l <"$MYSQL_BINLOG_TEST_LOG") == 2 ]]
echo 'PASS: lookup/statement failures propagate without fallback or retry'

# Source the real shared helper without running a destructive preparation step.
export RESET_MASTER=false
: >"$MYSQL_BINLOG_TEST_LOG"
source "$cur/test_prepare"
[[ ! -s "$MYSQL_BINLOG_TEST_LOG" ]]
export FAKE_MYSQL_VERSION=8.4.13.1
status=($(get_master_status db.example 3317 'test password'))
[[ ${status[*]} == 'mysql-bin.000001 157 uuid:1-5' ]]
expect_failure 23 bash -c 'source "$1/test_prepare"; FAIL_STATEMENT=true get_master_status db.example 3317 "test password"' _ "$cur"
echo 'PASS: shared status helper preserves fields and propagates SQL errors'

# Exercise the exact status call sites, including their output-file redirection.
export MYSQL_HOST1=db1.example MYSQL_HOST2=db2.example MYSQL_PORT1=3306 MYSQL_PORT2=3307
export MYSQL_PASSWORD1='test password' MYSQL_PASSWORD2='test password'
export TEST_DIR=$tmp TEST_NAME=mysql_binlog
for script in import_v10x duplicate_event; do
	while IFS= read -r command; do
		eval "$command"
		grep -Fx 'Position: 157' "$TEST_DIR/sql_res.$TEST_NAME.txt" >/dev/null
	done < <(grep 'mysql_binlog status' "$cur/../$script/run.sh")
done
echo 'PASS: direct status call sites retain vertical output for checkpoint/relay checks'

: >"$MYSQL_BINLOG_TEST_LOG"
RESET_MASTER=true MIXED_UPSTREAMS=true bash -eu -c 'source "$1/test_prepare"' _ "$cur"
grep -Fx -- '-uroot -hdb1.example -P3306 -e RESET MASTER' "$MYSQL_BINLOG_TEST_LOG" >/dev/null
grep -Fx -- '-uroot -hdb2.example -P3307 -e RESET BINARY LOGS AND GTIDS' "$MYSQL_BINLOG_TEST_LOG" >/dev/null
echo 'PASS: common preparation selects SQL per upstream; RESET_MASTER=false skips reset'
