# tests/lib.sh: sourced by every test first. A test never acts on a live site: it refuses to run where a coordinator daemon
# of a real site runs (a daemon whose config is not a test's own throwaway one under the temp dir) - the desk's - and
# COORD_TEST=1 makes config.load() refuse a state directory outside the temp dir. (A test's fake instance is this machine:
# cancel.sh's kill of every COORD_JOB= process there killed five live jobs' runners, 2026-12-15.)
export COORD_TEST=1
for p_ in $(pgrep -f "coordinator/cli.py daemon" 2>/dev/null); do
    c_=$( { tr '\0' '\n' < "/proc/$p_/environ"; } 2>/dev/null | sed -n 's/^COORD_CONFIG=//p')
    [ -n "$c_" ] || [ -e "/proc/$p_" ] || continue   # (gone since pgrep: another test's daemon - microbuild runs them in parallel)
    case $c_ in "${TMPDIR:-/tmp}"/tmp.*) ;;
    *) echo "REFUSED: a live coordinator daemon runs here (pid $p_, config ${c_:-unreadable}): run the tests on a machine without a site"; exit 2 ;;
    esac
done
unset p_ c_
