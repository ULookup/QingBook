package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"os"
	"path/filepath"
	"strconv"

	"github.com/minio/minio-go/v7"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
)

// Give every upload a private namespace in the shared content-addressed
// store. Garbage collection can then remove this part without deleting a
// byte-identical file still referenced by another message, avatar or post.
func partPrefix(upload string, index int32) []byte {
	return []byte("qb-part-v1\x00" + upload + "\x00" + strconv.Itoa(int(index)) + "\x00")
}

func WrapPart(upload string, index int32, data []byte) []byte {
	return append(partPrefix(upload, index), data...)
}

func GetPart(ctx context.Context, objects Objects, upload string, index int32, key string) ([]byte, error) {
	raw, err := objects.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	data, ok := bytes.CutPrefix(raw, partPrefix(upload, index))
	if !ok {
		return nil, p.Unavailable
	}
	return data, nil
}

// Only private chat parts created by WrapPart have an independent lifetime.
func DeletePart(ctx context.Context, objects Objects, key string) error {
	if !validKey.MatchString(key) {
		return p.Invalid
	}
	switch store := objects.(type) {
	case Local:
		err := os.Remove(filepath.Join(string(store), key))
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	case *S3:
		return store.client.RemoveObject(ctx, store.bucket, key, minio.RemoveObjectOptions{})
	default:
		return p.Unavailable
	}
}

// ChatJPEG normalizes orientation and alpha before dropping all metadata.
// Only the rendered images are stored, never the user's source bytes.
func ChatJPEG(r *commonpb.Avatar) (full, thumb []byte, width, height int32, err error) {
	if r == nil || len(r.Data) > 1<<20 {
		return nil, nil, 0, 0, p.Invalid
	}
	cfg, typ, err := image.DecodeConfig(bytes.NewReader(r.Data))
	if err != nil || (typ != "png" && typ != "jpeg") || "image/"+typ != r.ContentType || cfg.Width > 2048 || cfg.Width < 1 || cfg.Height > 2048 || cfg.Height < 1 {
		return nil, nil, 0, 0, p.Invalid
	}
	img, _, err := image.Decode(bytes.NewReader(r.Data))
	if err != nil {
		return nil, nil, 0, 0, p.Invalid
	}
	o := 1
	if typ == "jpeg" {
		o = orientation(r.Data)
	}
	w, h := cfg.Width, cfg.Height
	if o >= 5 {
		w, h = h, w
	}
	normal := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			sx, sy := x, y
			if o == 2 || o == 3 || o == 6 || o == 7 {
				sx = w - 1 - x
			}
			if o == 3 || o == 4 || o == 7 || o == 8 {
				sy = h - 1 - y
			}
			if o >= 5 {
				sx, sy = sy, sx
			}
			red, green, blue, a := img.At(sx, sy).RGBA()
			normal.SetRGBA(x, y, color.RGBA{R: uint8((red + 65535 - a) >> 8), G: uint8((green + 65535 - a) >> 8), B: uint8((blue + 65535 - a) >> 8), A: 255})
		}
	}
	var b bytes.Buffer
	if jpeg.Encode(&b, normal, &jpeg.Options{Quality: 85}) != nil || b.Len() > 1<<20 {
		return nil, nil, 0, 0, p.Invalid
	}
	full = b.Bytes()
	if longest := max(w, h); longest > 256 {
		sw, sh := max(1, w*256/longest), max(1, h*256/longest)
		small := image.NewRGBA(image.Rect(0, 0, sw, sh))
		for y := 0; y < sh; y++ {
			for x := 0; x < sw; x++ {
				var red, green, blue, n int
				for i := y * h / sh; i < (y+1)*h/sh; i++ {
					for j := x * w / sw; j < (x+1)*w/sw; j++ {
						c := normal.RGBAAt(j, i)
						red += int(c.R)
						green += int(c.G)
						blue += int(c.B)
						n++
					}
				}
				small.SetRGBA(x, y, color.RGBA{R: uint8(red / n), G: uint8(green / n), B: uint8(blue / n), A: 255})
			}
		}
		var out bytes.Buffer
		if jpeg.Encode(&out, small, &jpeg.Options{Quality: 78}) != nil {
			return nil, nil, 0, 0, p.Invalid
		}
		thumb = out.Bytes()
	} else {
		thumb = full
	}
	return full, thumb, int32(w), int32(h), nil
}

// Only inspect the first TIFF IFD inside a bounded JPEG APP1 segment. Invalid
// metadata has no effect on the decoded pixels or the stored representation.
func orientation(data []byte) int {
	if len(data) < 2 {
		return 1
	}
	for data = data[2:]; len(data) >= 4 && data[0] == 0xff; {
		marker := data[1]
		n := int(binary.BigEndian.Uint16(data[2:])) + 2
		if marker == 0xda || n < 4 || n > len(data) {
			break
		}
		segment := data[4:n]
		data = data[n:]
		v, ok := bytes.CutPrefix(segment, []byte("Exif\x00\x00"))
		if marker != 0xe1 || !ok || len(v) < 8 {
			continue
		}
		var order binary.ByteOrder
		switch string(v[:2]) {
		case "II":
			order = binary.LittleEndian
		case "MM":
			order = binary.BigEndian
		default:
			continue
		}
		offset := int(order.Uint32(v[4:]))
		if order.Uint16(v[2:]) != 42 || offset < 8 || offset > len(v)-2 {
			continue
		}
		count := order.Uint16(v[offset:])
		for entry := v[offset+2:]; count > 0 && len(entry) >= 12; entry = entry[12:] {
			count--
			if order.Uint16(entry) == 0x112 && order.Uint16(entry[2:]) == 3 && order.Uint32(entry[4:]) == 1 {
				if o := order.Uint16(entry[8:]); o >= 1 && o <= 8 {
					return int(o)
				}
			}
		}
	}
	return 1
}
