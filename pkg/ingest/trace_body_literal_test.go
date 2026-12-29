package ingest

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

// readBodyLiteral is limited to the synthetic fixture's flat JSON string
// maps. Unsupported or ambiguous data must never become a confirmed miss.
// The caller bounds the component. Each projected value and key has its own
// 64 KiB decoded byte limit. Unselected values are validated and discarded.
func readBodyLiteral(r io.Reader) (input, output string, complete bool) {
	br := bufio.NewReader(r)
	token := func() int {
		for {
			c, err := br.ReadByte()
			if err == io.EOF {
				return -1
			}
			if err != nil {
				return -2
			}
			if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
				return int(c)
			}
		}
	}
	if token() != '{' {
		return "", "", false
	}
	var seenInput, seenOutput bool
	first := true
	for c := token(); c != '}'; c = token() {
		if !first {
			if c != ',' {
				return "", "", false
			}
			c = token()
		}
		first = false
		if c != '"' {
			return "", "", false
		}
		key, ok := literalString(br, true)
		if !ok || token() != ':' || token() != '"' {
			return "", "", false
		}
		in, out := key == "langfuse.trace.input", key == "langfuse.trace.output"
		if (in && seenInput) || (out && seenOutput) {
			return "", "", false
		}
		value, ok := literalString(br, in || out)
		if !ok {
			return "", "", false
		}
		if in {
			input, seenInput = value, true
		}
		if out {
			output, seenOutput = value, true
		}
	}
	if token() != -1 {
		return "", "", false
	}
	return input, output, true
}

// literalString consumes the bytes after the opening quote, including the
// closing quote. Decoder.Token would allocate the full skipped string.
func literalString(br *bufio.Reader, keep bool) (string, bool) {
	var value strings.Builder
	for {
		ch, n, err := br.ReadRune()
		if err != nil || ch < ' ' || (ch == utf8.RuneError && n == 1) {
			return "", false
		}
		if ch == '"' {
			return value.String(), true
		}
		if ch == '\\' {
			esc, err := br.ReadByte()
			if err != nil {
				return "", false
			}
			switch esc {
			case '"', '\\', '/':
				ch = rune(esc)
			case 'b', 'f', 'n', 'r', 't':
				ch = rune("\b\f\n\r\t"[strings.IndexByte("bfnrt", esc)])
			case 'u':
				ch = literalHex(br)
				if utf16.IsSurrogate(ch) {
					var next [2]byte
					if _, err = io.ReadFull(br, next[:]); err != nil || next != [2]byte{'\\', 'u'} {
						return "", false
					}
					ch = utf16.DecodeRune(ch, literalHex(br))
					if ch == utf8.RuneError {
						return "", false
					}
				}
				if ch < 0 {
					return "", false
				}
			default:
				return "", false
			}
		}
		if keep {
			value.WriteRune(ch)
			if value.Len() > 64<<10 {
				return "", false
			}
		}
	}
}

func literalHex(br *bufio.Reader) rune {
	var buf [4]byte
	if _, err := io.ReadFull(br, buf[:]); err != nil {
		return -1
	}
	n, err := strconv.ParseUint(string(buf[:]), 16, 16)
	if err != nil {
		return -1
	}
	return rune(n)
}

func TestReadBodyLiteral(t *testing.T) {
	const exact = 64 << 10
	word := strings.Repeat("😀", exact/4)
	for _, tc := range []struct{ raw, input, output string }{
		{" \t{}\n", "", ""},
		{`{"qa.filler":"langfuse.trace.output","not.langfuse.trace.input":"ignored"}`, "", ""},
		{`{"langfuse.trace.output":"\ud83d\ude00\u0000\/\"\\","langfuse.trace.\u0069nput":"发布\n前"}`, "发布\n前", "😀\x00/\"\\"},
		{`{"langfuse.trace.input":"` + word + `"}`, word, ""},
	} {
		in, out, ok := readBodyLiteral(iotest.OneByteReader(strings.NewReader(tc.raw)))
		require.True(t, ok)
		require.Equal(t, tc.input, in)
		require.Equal(t, tc.output, out)
	}
	for _, raw := range []string{
		`{"langfuse.trace.input":"","langfuse.trace.\u0069nput":"other"}`,
		`{"langfuse.trace.output":"a","langfuse.trace.output":"a"}`,
		`{"langfuse.trace.input":"` + word + `x"}`,
		`{"langfuse.trace.output":false}`, `{"nested":{"langfuse.trace.output":"x"}}`,
		`{"langfuse.trace.input":"early","qa.filler":"\x01"}`,
		`{"bad":"\ud800"}`, `{"bad":"\ud800\u0041"}`, `{"bad":"\udc01"}`, `{"bad":"\u00xz"}`,
		`{"bad":"` + "\xff" + `"}`, `{"bad":"` + "\n" + `"}`,
		`{"x":"y",}`, `{"x":"y" "x":"z"}`, `{"x":"`, `{"x":""`, `{} {}`, `{}` + "\x00", "", `null`,
	} {
		in, out, ok := readBodyLiteral(strings.NewReader(raw))
		require.False(t, ok)
		require.Empty(t, in)
		require.Empty(t, out)
	}
}

func literalFillerStream() io.Reader {
	return io.MultiReader(strings.NewReader(`{"qa.filler":"`), io.LimitReader(literalFiller{}, 6<<20), strings.NewReader(`","langfuse.trace.output":"归档验证完成"}`))
}

func TestReadBodyLiteralStreamsFiller(t *testing.T) {
	in, out, ok := readBodyLiteral(literalFillerStream())
	require.True(t, ok)
	require.Empty(t, in)
	require.Equal(t, "归档验证完成", out)
}

type literalFiller struct{}

func (literalFiller) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'q'
	}
	return len(p), nil
}

func BenchmarkReadBodyLiteralStreamsFiller(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, out, ok := readBodyLiteral(literalFillerStream()); !ok || out != "归档验证完成" {
			b.Fatal("unexpected projection")
		}
	}
}
