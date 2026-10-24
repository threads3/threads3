// Command report prints users sorted by name.
package main

import (
	"fmt"
	"sort"

	"evaltask/internal/service"
	"evaltask/internal/store"
)

func main() {
	st := store.New()
	st.Add(store.User{ID: 1, Name: "carol", Active: true})
	st.Add(store.User{ID: 2, Name: "alice"})
	st.Add(store.User{ID: 3, Name: "bob", Active: true})
	svc := service.New(st)

	users := svc.Users()
	sort.Slice(users, func(i, j int) bool { return users[i].Name < users[j].Name })
	for _, u := range users {
		fmt.Println(u.ID, u.Name)
	}
	fmt.Println("first user:", svc.Users()[0].Name)
}
