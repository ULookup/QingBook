package messagestore

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	pb "qingbook/internal/services/message/proto"
)

func (s *Service) StoreBeginChatFile(ctx context.Context, r *pb.FileStart) (*pb.UploadStatus, error) {
	if r.Size < 1 || r.Size > maxFile || !validCommandHash(r.Digest) || !strings.HasPrefix(r.ConversationId, "g-") ||
		!p.ValidText(r.Name, 120) || strings.TrimSpace(r.Name) != r.Name || !strings.HasSuffix(strings.ToLower(r.Name), ".pdf") ||
		strings.ContainsAny(r.Name, "/\\:") || strings.IndexFunc(r.Name, func(c rune) bool { return unicode.IsControl(c) || unicode.Is(unicode.Cf, c) }) >= 0 {
		return nil, p.Invalid
	}
	u, err := s.reserveUpload(ctx, ChatUpload{CID: r.ConversationId, Owner: p.UID(ctx), Epoch: r.MembershipEpoch, ClientID: r.ClientMsgId, Kind: "pdf", Digest: r.Digest, Command: p.Digest(r), Size: r.Size, Name: r.Name})
	if err != nil {
		return nil, err
	}
	return s.fileStatus(ctx, u)
}

func (s *Service) fileStatus(ctx context.Context, u *ChatUpload) (*pb.UploadStatus, error) {
	out := u.status()
	if out.State != "uploading" {
		return out, nil
	}
	sh := s.Route(u.CID)
	var present []int32
	if err := sh.On(sh.DB.WithContext(ctx), ChatPart{}).Where(p.Fields{"upload_id": u.ID, "ready": true}).Pluck("part_index", &present).Error; err != nil {
		return nil, err
	}
	for i := int32(0); i < u.partCount(); i++ {
		if !slices.Contains(present, i) {
			out.MissingParts = append(out.MissingParts, i)
		}
	}
	return out, nil
}

func (s *Service) StorePutChatFilePart(ctx context.Context, r *pb.FileChunk) (*pb.UploadStatus, error) {
	sh := s.Route(r.ConversationId)
	u, err := sh.loadUpload(sh.DB.WithContext(ctx), p.UID(ctx), r, "pdf")
	if err != nil {
		return nil, err
	}
	if r.Index < 0 || r.Index >= u.partCount() || int64(len(r.Data)) != min(partSize, u.Size-int64(r.Index)*partSize) || p.Hash(r.Data) != r.Digest {
		return nil, p.Invalid
	}
	if err = s.savePart(ctx, u, r.Index, r.Data); err != nil {
		return nil, err
	}
	return s.StoreGetChatFileStatus(ctx, &pb.FileUpload{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, UploadId: r.UploadId})
}

func (s *Service) StoreGetChatFileStatus(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	sh := s.Route(r.ConversationId)
	u, err := sh.loadUpload(sh.DB.WithContext(ctx), p.UID(ctx), r, "pdf")
	if err != nil {
		return nil, err
	}
	return s.fileStatus(ctx, u)
}

func (s *Service) StoreCancelChatFile(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	sh := s.Route(r.ConversationId)
	err := sh.write(ctx, "cancel_file", func(tx *gorm.DB) error {
		u, err := sh.loadUpload(p.Lock(tx), p.UID(ctx), r, "pdf")
		if err != nil {
			return err
		}
		switch u.stateAt(p.Now()) {
		case "bound", "revoked":
			return p.Conflict
		case "cancelled", "rejected", "expired":
			return nil
		}
		return sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID}).Updates(p.Fields{"state": "cancelled", "expires_at": p.Now(), "scan_until": 0}).Error
	})
	if err != nil {
		return nil, err
	}
	return s.StoreGetChatFileStatus(ctx, r)
}

// Accept one classic cross-reference subsection. Check the declared in-use
// offsets against the object headers, instead of trusting magic strings found
// in arbitrary payloads. Bound the number and length of fields we parse.
func classicXref(body []byte, start int) bool {
	table, ok := bytes.CutPrefix(body[start:], []byte("xref"))
	if !ok || len(table) == 0 || table[0] != '\r' && table[0] != '\n' {
		return false
	}
	const space = " \r\n\t"
	token := func() string {
		table = bytes.TrimLeft(table, space)
		i := bytes.IndexAny(table[:min(12, len(table))], space)
		if i < 1 {
			return ""
		}
		value := string(table[:i])
		table = table[i:]
		return value
	}
	if token() != "0" {
		return false
	}
	n, err := strconv.Atoi(token())
	if err != nil || n < 4 || n > 65536 {
		return false
	}
	for id := 0; id < n; id++ {
		address, gen, kind := token(), token(), token()
		offset, e1 := strconv.Atoi(address)
		version, e2 := strconv.Atoi(gen)
		if len(address) != 10 || len(gen) != 5 || e1 != nil || e2 != nil || offset < 0 || version < 0 || version > 65535 {
			return false
		}
		if kind == "f" {
			continue
		}
		if kind != "n" || id == 0 || offset < 9 || offset >= start {
			return false
		}
		header := strconv.Itoa(id) + " " + strconv.Itoa(version) + " obj"
		if !bytes.HasPrefix(body[offset:start], []byte(header)) {
			return false
		}
	}
	trailer, ok := bytes.CutPrefix(bytes.TrimSpace(table), []byte("trailer"))
	trailer = bytes.TrimSpace(trailer)
	return ok && bytes.HasPrefix(trailer, []byte("<<")) && bytes.HasSuffix(trailer, []byte(">>")) && bytes.Contains(trailer, []byte("/Root")) && bytes.Contains(trailer, []byte("/Size"))
}

// Only accept classic, single-revision PDFs. Compressed object dictionaries,
// executable and embedded content, encryption, external references and name
// escapes are excluded before invoking the mandatory scanner. This format
// gate is deliberately conservative and cannot replace malware scanning.
func staticPDF(data []byte) bool {
	if len(data) < 40 || !bytes.HasPrefix(data, []byte("%PDF-1.")) || data[7] < '0' || data[7] > '7' || (data[8] != '\n' && data[8] != '\r') {
		return false
	}
	body, ok := bytes.CutSuffix(bytes.TrimSpace(data), []byte("%%EOF"))
	if !ok || bytes.Contains(body, []byte("%%EOF")) {
		return false
	}
	prefix, suffix, ok := bytes.Cut(body, []byte("startxref"))
	if !ok {
		return false
	}
	suffix = bytes.TrimSpace(suffix)
	if len(suffix) > 10 {
		return false
	}
	start, err := strconv.Atoi(string(suffix))
	if err != nil || start < 9 || start >= len(prefix) || !classicXref(prefix, start) {
		return false
	}
	if !bytes.Contains(prefix[:start], []byte("/Catalog")) || !bytes.Contains(prefix[:start], []byte("/Page")) {
		return false
	}
	for {
		i := bytes.IndexByte(prefix, '/')
		if i < 0 {
			return true
		}
		prefix = prefix[i+1:]
		n := 0
		for n < len(prefix) && n <= 127 && strings.IndexByte("\x00\t\n\f\r ()<>[]{}/%", prefix[n]) < 0 {
			if prefix[n] == '#' {
				return false
			}
			n++
		}
		if n > 127 {
			return false
		}
		switch string(prefix[:n]) {
		case "ObjStm", "XRef", "XRefStm", "Encrypt", "Crypt", "JavaScript", "JS", "Launch", "EmbeddedFile", "EmbeddedFiles", "EF", "Filespec", "OpenAction", "AA", "Action", "RichMedia", "Sound", "Movie", "3D", "AcroForm", "XFA", "URI", "GoToR", "SubmitForm", "ImportData", "Rendition", "Prev":
			return false
		}
		prefix = prefix[n:]
	}
}

func (s *Service) scanDocument(ctx context.Context, u *ChatUpload, parts []ChatPart) error {
	doc := make([]byte, 0, u.Size)
	for _, part := range parts {
		data, err := media.GetPart(ctx, s.Objects, u.ID, part.Index, part.ObjectKey)
		if err != nil {
			return p.Unavailable
		}
		doc = append(doc, data...)
	}
	if int64(len(doc)) != u.Size || p.Hash(doc) != u.Digest || !staticPDF(doc) {
		return p.Invalid
	}
	if s.ScanPDF == nil {
		return p.Unavailable
	}
	return s.ScanPDF(ctx, doc)
}

// Finish is both the scan request and its retry command. A lease permits
// recovery after a crash. A late result cannot override cancellation,
// expiration, or a newer scan. No SQL transaction spans the scanner RPC.
func (s *Service) StoreFinishChatFile(ctx context.Context, r *pb.FileUpload) (*pb.UploadStatus, error) {
	if !acquireMedia(&s.mediaCalls.scanning, 2) {
		return nil, p.Limited
	}
	defer s.mediaCalls.scanning.Add(-1)
	sh := s.Route(r.ConversationId)
	var u *ChatUpload
	var parts []ChatPart
	var lease int64
	err := sh.write(ctx, "claim_scan", func(tx *gorm.DB) error {
		var err error
		u, err = sh.loadUpload(p.Lock(tx), p.UID(ctx), r, "pdf")
		if err != nil {
			return err
		}
		now := p.Now()
		state := u.stateAt(now)
		if (state != "uploading" && state != "scanning") || u.ScanUntil > now {
			return nil
		}
		if err = sh.On(tx, ChatPart{}).Where(p.Fields{"upload_id": u.ID, "ready": true}).Order(p.Asc("part_index")).Find(&parts).Error; err != nil {
			return err
		}
		if int32(len(parts)) != u.partCount() {
			return p.Conflict
		}
		lease = now + (30 * time.Second).Milliseconds()
		return sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID}).Updates(p.Fields{"state": "scanning", "scan_until": lease}).Error
	})
	if err != nil {
		return nil, err
	}
	if lease == 0 {
		return u.status(), nil
	}
	state := "ready"
	scanErr := s.scanDocument(ctx, u, parts)
	if errors.Is(scanErr, p.Invalid) {
		state = "rejected"
	} else if scanErr != nil {
		state = "scanning"
	}
	err = sh.write(ctx, "finish_scan", func(tx *gorm.DB) error {
		now := p.Now()
		updates := p.Fields{"state": state, "scan_until": 0}
		if state == "rejected" {
			updates["expires_at"] = now
		}
		result := sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID, "state": "scanning", "scan_until": lease}).Where(p.Gt("expires_at", now)).Updates(updates)
		if result.Error != nil || result.RowsAffected == 0 || state == "scanning" {
			return result.Error
		}
		return p.Emit(ctx, tx, p.Event{Kind: "file.scan_completed", Users: []string{u.Owner}, Key: u.ID, Version: 1})
	})
	if err != nil {
		return nil, err
	}
	return s.StoreGetChatFileStatus(ctx, r)
}

func (s *Service) StoreReadChatFilePart(ctx context.Context, r *pb.FilePartQuery) (*pb.FilePart, error) {
	data, more, err := s.readPart(ctx, r.ConversationId, r.MessageId, "pdf", r.Index)
	if err != nil {
		return nil, err
	}
	return &pb.FilePart{Data: data, Digest: p.Hash(data), Index: r.Index, HasMore: more}, nil
}

// Cursor scopes are derived from the authorized request, never from the
// client's encoded position. Pages may become sparse after personal deletion.
func pageScope(uid, cid string, epoch int64, object string) string {
	return p.Hash([]byte(uid + "\x00" + cid + "\x00" + strconv.FormatInt(epoch, 10) + "\x00" + object))
}

func (s *Service) StoreListGroupFiles(ctx context.Context, r *pb.FileListQuery) (*pb.GroupFiles, error) {
	sh := s.Route(r.ConversationId)
	scope := pageScope(p.UID(ctx), r.ConversationId, r.MembershipEpoch, "files")
	before, binding, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || before > 0 && binding != scope {
		return nil, p.Invalid
	}
	q := sh.On(sh.DB.WithContext(ctx), ChatUpload{}).Where(p.Fields{"cid": r.ConversationId, "state": "bound", "kind": "pdf"})
	if before != 0 {
		q = q.Where(p.Lt("seq", before))
	}
	var rows []ChatUpload
	limit := p.Limit(r.Limit)
	if err = q.Order(p.Desc("seq")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(pb.GroupFiles)
	if len(rows) > limit {
		rows = rows[:limit]
		out.Next = p.Cursor(rows[limit-1].Seq, scope)
	}
	for _, u := range rows {
		out.Files = append(out.Files, &pb.GroupFile{MessageId: u.MID, SenderId: u.Owner, Seq: u.Seq, ServerTime: u.SentAt, Name: u.Name, Size: u.Size, Digest: u.Digest})
	}
	return out, nil
}
