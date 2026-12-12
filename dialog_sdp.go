package sipgo

import (
	"fmt"
	"mime"
	"strings"
	"time"

	"github.com/emiago/sipgo/sip"
)

// RFC 3261 §13.2.2.4 requires an answer in the ACK when the 2xx carries
// the offer. No media is needed on a fork we are about to release. RFC 3264
// §6 keeps the offered media descriptions in order and rejects each with port 0.
func rejectForkOffer(ack *sip.Request, response *sip.Response) {
	contentType := response.ContentType()
	if contentType == nil || len(response.Body()) == 0 {
		return
	}
	mediaType, _, err := mime.ParseMediaType(contentType.Value())
	if err != nil || mediaType != "application/sdp" {
		return
	}
	var answer strings.Builder
	id := time.Now().UnixNano()
	fmt.Fprintf(&answer, "v=0\r\no=- %d %d IN IP4 0.0.0.0\r\ns=-\r\nc=IN IP4 0.0.0.0\r\n", id, id)
	hasTiming, hasMedia := false, false
	for _, raw := range strings.Split(string(response.Body()), "\n") {
		line := strings.TrimSuffix(raw, "\r")
		switch {
		case strings.HasPrefix(line, "m="):
			fields := strings.Fields(line)
			if len(fields) < 4 {
				return
			}
			if !hasTiming {
				answer.WriteString("t=0 0\r\n")
				hasTiming = true
			}
			hasMedia = true
			fields[1] = "0"
			answer.WriteString(strings.Join(fields, " ") + "\r\na=inactive\r\n")
		case !hasMedia && strings.HasPrefix(line, "t="):
			hasTiming = true
			answer.WriteString(line + "\r\n")
		case !hasMedia && hasTiming && strings.HasPrefix(line, "r="):
			answer.WriteString(line + "\r\n")
		case hasMedia && (strings.HasPrefix(line, "a=rtpmap:") || strings.HasPrefix(line, "a=fmtp:") || strings.HasPrefix(line, "a=mid:")):
			answer.WriteString(line + "\r\n")
		}
	}
	if hasMedia {
		ack.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
		ack.SetBody([]byte(answer.String()))
	}
}
