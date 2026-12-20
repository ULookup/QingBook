package media

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"testing"

	commonpb "qingbook/internal/rpc/proto"
)

func TestChatJPEGRemovesMetadataAndRotates(t *testing.T) {
	img := image.NewGray(image.Rect(0, 0, 340, 120))
	for y := range 120 {
		for x := range 170 {
			img.SetGray(x, y, color.Gray{Y: 255})
		}
	}
	var raw bytes.Buffer
	if err := jpeg.Encode(&raw, img, nil); err != nil {
		t.Fatal(err)
	}
	exif := []byte("Exif\x00\x00II*\x00\x08\x00\x00\x00\x01\x00\x12\x01\x03\x00\x01\x00\x00\x00\x06\x00\x00\x00\x00\x00\x00\x00private-location")
	var withEXIF bytes.Buffer
	withEXIF.Write([]byte{0xff, 0xd8, 0xff, 0xe1})
	if err := binary.Write(&withEXIF, binary.BigEndian, uint16(len(exif)+2)); err != nil {
		t.Fatal(err)
	}
	withEXIF.Write(exif)
	withEXIF.Write(raw.Bytes()[2:])
	full, thumbnail, w, h, err := ChatJPEG(&commonpb.Avatar{ContentType: "image/jpeg", Data: withEXIF.Bytes()})
	if err != nil || w != 120 || h != 340 {
		t.Fatal("wrong geometry", w, h, err)
	}
	for _, data := range [][]byte{full, thumbnail} {
		if bytes.Contains(data, []byte("private-location")) || bytes.Contains(data, []byte("Exif")) {
			t.Fatal("retained metadata")
		}
		out, err := jpeg.Decode(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		bright, _, _, _ := out.At(10, 10).RGBA()
		dark, _, _, _ := out.At(10, 230).RGBA()
		if bright < 60000 || dark > 1000 {
			t.Fatal("invalid orientation")
		}
	}
}

func TestChatJPEGWhiteBackground(t *testing.T) {
	var raw bytes.Buffer
	if err := png.Encode(&raw, image.NewRGBA(image.Rect(0, 0, 2, 1))); err != nil {
		t.Fatal(err)
	}
	full, _, _, _, err := ChatJPEG(&commonpb.Avatar{ContentType: "image/png", Data: raw.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	out, err := jpeg.Decode(bytes.NewReader(full))
	if err != nil {
		t.Fatal(err)
	}
	r, g, b, _ := out.At(0, 0).RGBA()
	if min(r, g, b) < 65000 {
		t.Fatal("transparent pixels not composited on white")
	}
}
