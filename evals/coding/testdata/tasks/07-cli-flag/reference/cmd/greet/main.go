// Command greet prints a greeting.
package main

import (
	"flag"
	"fmt"
	"strings"
)

func main() {
	name := flag.String("name", "world", "who to greet")
	upper := flag.Bool("upper", false, "print in upper case")
	flag.Parse()
	msg := fmt.Sprintf("Hello, %s!", *name)
	if *upper {
		msg = strings.ToUpper(msg)
	}
	fmt.Println(msg)
}
