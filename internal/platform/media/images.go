package media

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	_ "image/png"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
)

// PutImage re-encodes bounded images and strips embedded metadata before
// private storage. Authorization stays with the owning domain.
func PutImage(ctx context.Context, objects Objects, r *commonpb.Avatar) (string, error) {
	if len(r.Data) > 1024*1024 {
		return "", p.Invalid
	}
	cfg, typ, err := image.DecodeConfig(bytes.NewReader(r.Data))
	if err != nil || cfg.Width > 2048 || cfg.Height > 2048 || cfg.Width < 1 || cfg.Height < 1 || r.ContentType != "image/"+typ {
		return "", p.Invalid
	}
	img, _, err := image.Decode(bytes.NewReader(r.Data))
	if err != nil {
		return "", p.Invalid
	}
	var buf bytes.Buffer
	if err = jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil || buf.Len() > 1024*1024 {
		return "", p.Invalid
	}
	return objects.Put(ctx, buf.Bytes())
}
