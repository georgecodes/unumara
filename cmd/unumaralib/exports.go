package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"unsafe"
)

// Every string returned here is malloc'd and owned by the caller, who frees
// it with UnumaraFree. An empty string is "no error", and is still a buffer
// to free: a NULL return would need its own convention and a second rule.

// UnumaraStart starts the node from a JSON object of settings, keyed by the
// node's flag names. It returns "" on success or the error text.
//
//export UnumaraStart
func UnumaraStart(configJSON *C.char) *C.char {
	if err := start(C.GoString(configJSON)); err != nil {
		return C.CString(err.Error())
	}
	return C.CString("")
}

// UnumaraStop stops the running node. "" on success or the error text.
//
//export UnumaraStop
func UnumaraStop() *C.char {
	if err := stopNode(); err != nil {
		return C.CString(err.Error())
	}
	return C.CString("")
}

// UnumaraStatus reports the node as JSON: at least {"running":bool}, and
// while running the client address as "client":"host:port".
//
//export UnumaraStatus
func UnumaraStatus() *C.char {
	raw, err := json.Marshal(status())
	if err != nil {
		return C.CString(`{"running":false,"error":"encoding status"}`)
	}
	return C.CString(string(raw))
}

// UnumaraFree releases a string returned by the other calls.
//
//export UnumaraFree
func UnumaraFree(s *C.char) {
	C.free(unsafe.Pointer(s))
}

// A c-archive still needs a main; it is never run.
func main() {}
