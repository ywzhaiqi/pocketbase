package fileblob

import (
	"encoding/json"
	"fmt"
	"mime"
	"os"
	"path/filepath"
	"strings"

	"github.com/gabriel-vasile/mimetype"
)

// Largely copied from gocloud.dev/blob/fileblob to apply the same
// retrieve and write side-car .attrs rules.
//
// -------------------------------------------------------------------
// Copyright 2018 The Go Cloud Development Kit Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// -------------------------------------------------------------------

const attrsExt = ".attrs"

var errAttrsExt = fmt.Errorf("file extension %q is reserved", attrsExt)

// xattrs stores extended attributes for an object. The format is like
// filesystem extended attributes, see
// https://www.freedesktop.org/wiki/CommonExtendedAttributes.
type xattrs struct {
	CacheControl       string            `json:"user.cache_control"`
	ContentDisposition string            `json:"user.content_disposition"`
	ContentEncoding    string            `json:"user.content_encoding"`
	ContentLanguage    string            `json:"user.content_language"`
	ContentType        string            `json:"user.content_type"`
	Metadata           map[string]string `json:"user.metadata"`
	MD5                []byte            `json:"md5"`
}

// setAttrs creates a "path.attrs" file along with blob to store the attributes,
// it uses JSON format.
func setAttrs(path string, xa xattrs) error {
	f, err := os.Create(path + attrsExt)
	if err != nil {
		return err
	}

	if err := json.NewEncoder(f).Encode(xa); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}

	return f.Close()
}

// readAttrs looks at the "path.attrs" file to retrieve the attributes and
// decodes them into a xattrs struct.
// The second return value reports whether the sidecar file exists.
func readAttrs(path string) (xattrs, bool, error) {
	f, err := os.Open(path + attrsExt)
	if err != nil {
		if os.IsNotExist(err) {
			return xattrs{}, false, nil
		}
		return xattrs{}, false, err
	}

	xa := new(xattrs)
	if err := json.NewDecoder(f).Decode(xa); err != nil {
		f.Close()
		return xattrs{}, true, err
	}

	return *xa, true, f.Close()
}

// getAttrs returns the stored sidecar attributes. When the sidecar is missing
// (e.g. local files written without metadata), it derives the ContentType from
// the file content/extension instead of defaulting to application/octet-stream.
func getAttrs(path string) (xattrs, error) {
	xa, found, err := readAttrs(path)
	if err != nil {
		return xattrs{}, err
	}
	if found {
		return xa, nil
	}
	return xattrs{
		ContentType: detectContentType(path),
	}, nil
}

// detectContentType sniffs the content type from the file content and falls
// back to the extension for empty or unrecognized files.
func detectContentType(path string) string {
	if fi, err := os.Stat(path); err == nil && fi.Size() > 0 {
		if f, err := os.Open(path); err == nil {
			mt, detectErr := mimetype.DetectReader(f)
			f.Close()
			if detectErr == nil && mt != nil {
				if ct := mt.String(); ct != "" && ct != "application/octet-stream" {
					return ct
				}
			}
		}
	}
	if ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(path))); ct != "" {
		return ct
	}
	return "application/octet-stream"
}
