package auth

import "crypto/rand"

// randomRead is a thin seam over crypto/rand so tests can stub it if needed.
var randomRead = rand.Read
