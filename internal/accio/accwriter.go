/*
   Copyright 2026 Josh Deprez

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package accio

import (
	"fmt"
	"io"
)

// AccWriter is a helper for [io.WriterTo] implementations. It is not a
// WriterTo itself. It sacrifices early returns for a shorter syntax. However,
// it won't continue writing to the destination writer after detecting an error.
type AccWriter struct {
	w   io.Writer
	n   int64
	err error
}

// NewAccWriter wraps a writer with an AccWriter.
func NewAccWriter(w io.Writer) AccWriter { return AccWriter{w: w} }

// State returns the number of bytes written, and any error.
func (a *AccWriter) State() (int64, error) {
	return a.n, a.err
}

// Write8 writes 1 byte.
func (a *AccWriter) Write8(x uint8) {
	a.Write([]byte{x})
}

// Write8 writes a big-endian uint16.
func (a *AccWriter) Write16(x uint16) {
	// Could do this with:
	//     binary.Write(a.w, binary.BigEndian, x)
	// - but don't wanna
	a.Write([]byte{byte(x >> 8), byte(x & 0xff)})
}

// Write writes b to the writer.
func (a *AccWriter) Write(b []byte) {
	if a.err != nil {
		return
	}
	n, err := a.w.Write(b)
	a.n += int64(n)
	a.err = err
}

// WriteString writes s to the writer.
func (a *AccWriter) WriteString(s string) {
	a.Write([]byte(s))
}

// WritePString writes s to the writer with a 1-byte length prefix
// (a Pascal-style string).
func (a *AccWriter) WritePString(s string) {
	if len(s) > 255 && a.err != nil {
		a.err = fmt.Errorf("string too long (%d bytes) for 1-byte length prefix", len(s))
		return
	}
	a.Write8(byte(len(s)))
	a.Write([]byte(s))
}

// WriteTo passes the wrapped writer to wt.WriteTo (said another way, wt is
// written to the wrapped writer).
func (a *AccWriter) WriteTo(wt io.WriterTo) {
	if a.err != nil {
		return
	}
	n, err := wt.WriteTo(a.w)
	a.n += n
	a.err = err
}
