package eval

import "time"

// timeNowMilli returns the current time in Unix milliseconds.
func timeNowMilli() int64 {
	return time.Now().UnixMilli()
}

// timeNowMilliNano returns a high-entropy suffix for unique emails.
func timeNowMilliNano() int64 {
	return time.Now().UnixNano()
}
