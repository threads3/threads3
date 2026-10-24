# the agent added at least one new test function of its own
n=$(grep -hc '^func Test' *_test.go | paste -sd+ - | bc)
# baseline: 1 visible + 1 hidden
[ "$n" -ge 3 ] || { echo "no new tests added"; exit 1; }
