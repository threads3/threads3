# no remaining references to the old name
if grep -rn "calcTotal" --include=*.go . ; then echo "calcTotal still referenced"; exit 1; fi
