package webseed

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
)

func TestClientPrepareRequestHooks(t *testing.T) {
	var gotHeader http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("hello"))
	}))
	defer srv.Close()

	info := &metainfo.Info{
		Name:        "a.bin",
		Length:      5,
		PieceLength: 5,
		Pieces:      make([]byte, metainfo.HashSize),
	}
	idx := info.FileSegmentsIndex()
	cl := &Client{
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		HttpClient: srv.Client(),
		Url:        srv.URL + "/a.bin",
		RequestHeader: http.Header{
			"X-Test": []string{"v1"},
		},
		UserAgent: "custom-ua/1.0",
		HttpRequestDirector: func(req *http.Request) error {
			req.Header.Set("X-Directed", "yes")
			return nil
		},
	}
	cl.SetInfo(info, &idx)

	req := cl.StartNewRequest(context.Background(), RequestSpec{Start: 0, Length: 5}, cl.Logger)
	body, err := io.ReadAll(req.Body)
	req.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "hello" {
		t.Fatalf("body = %q, want hello", body)
	}
	if gotHeader.Get("X-Test") != "v1" || gotHeader.Get("User-Agent") != "custom-ua/1.0" || gotHeader.Get("X-Directed") != "yes" {
		t.Fatalf("unexpected headers: %#v", gotHeader)
	}

	cl.HttpRequestDirector = func(*http.Request) error {
		return errors.New("director boom")
	}
	req2 := cl.StartNewRequest(context.Background(), RequestSpec{Start: 0, Length: 5}, cl.Logger)
	_, err = io.ReadAll(req2.Body)
	req2.Close()
	if err == nil {
		t.Fatal("expected error from HttpRequestDirector")
	}
}
