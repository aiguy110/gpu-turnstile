package node

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProcesses(t *testing.T) {
	ctx := t.Context()
	p, err := NewProcesses(filepath.Join(t.TempDir(), "logs"), []string{"PATH=" + os.Getenv("PATH"), "A=image", "B=image"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	run := func(name, script string, mounts ...Mount) {
		t.Helper()
		spec := RunSpec{Name: name, Command: []string{"sh", "-c", script}, Env: map[string]string{"B": "job"}, Labels: map[string]string{"l": "1"}, Mounts: mounts}
		if _, err := p.Start(ctx, spec); err != nil {
			t.Fatal(err)
		}
	}
	code := func(name string, want int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if got, err := p.Wait(ctx, name); got != want || err != nil {
			t.Errorf("%s exited %d, %v; want %d", name, got, err, want)
		}
	}

	// Mounts replace empty directories and files of the image only.
	image, host := t.TempDir(), t.TempDir()
	os.Mkdir(filepath.Join(image, "out"), 0o755)
	os.WriteFile(filepath.Join(image, "in"), []byte("image"), 0o644)
	os.WriteFile(filepath.Join(host, "blob"), []byte("blob"), 0o444)
	out := Mount{Host: filepath.Join(host, "out"), Container: filepath.Join(image, "out") + "/"}
	in := Mount{Host: filepath.Join(host, "blob"), Container: filepath.Join(image, "in")}
	os.Mkdir(out.Host, 0o755)
	run("a", `echo "$A $B"; cat "`+in.Container+`" >"`+out.Container+`f"; echo err >&2; exit 3`, out, in)
	code("a", 3)
	if got, _ := os.ReadFile(filepath.Join(out.Host, "f")); string(got) != "blob" {
		t.Errorf("output = %q", got)
	}
	var log bytes.Buffer
	if err := p.Logs(ctx, "a", true, &log); err != nil || log.String() != "image job\nerr\n" {
		t.Errorf("log = %q, %v", log.String(), err)
	}
	run("a2", "true", out, in) // another attempt
	code("a2", 0)
	full := Mount{Host: host, Container: image}
	if _, err := p.Start(ctx, RunSpec{Name: "b", Command: []string{"true"}, Mounts: []Mount{full}}); err == nil {
		t.Error("mounted over a directory with files")
	}
	if _, err := p.Start(ctx, RunSpec{Name: "b"}); err == nil || !strings.Contains(err.Error(), "no command") {
		t.Errorf("without a command: %v", err)
	}

	// SIGTERM can be handled; what ignores it is killed after the grace.
	started := func(name string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			var b bytes.Buffer
			if p.Logs(ctx, name, false, &b); b.Len() > 0 {
				return
			}
			if time.Now().After(end) {
				t.Fatalf("%s does not run", name)
			}
		}
	}
	run("polite", `trap 'exit 7' TERM; echo up; while :; do sleep 0.01; done`)
	started("polite")
	if err := p.Stop(ctx, "polite", 10*time.Second); err != nil {
		t.Error(err)
	}
	code("polite", 7)
	run("stubborn", `trap '' TERM; echo up; while :; do sleep 0.01; done`)
	started("stubborn")
	if got, _ := p.List(ctx, "l", "1"); len(got) != 4 || !got["stubborn"] || got["a"] {
		t.Errorf("list = %v", got)
	}
	if err := p.Stop(ctx, "stubborn", 50*time.Millisecond); err != nil {
		t.Error(err)
	}
	code("stubborn", 137)

	// Background processes end with the first one.
	beat := filepath.Join(host, "beat")
	run("parent", `(while :; do echo >>"`+beat+`"; sleep 0.01; done) & sleep 0.1`)
	code("parent", 0)
	size := func() int64 {
		info, err := os.Stat(beat)
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	time.Sleep(50 * time.Millisecond)
	before := size()
	time.Sleep(100 * time.Millisecond)
	if size() != before {
		t.Error("a background process outlived its job")
	}

	if err := p.Remove(ctx, "parent"); err != nil {
		t.Error(err)
	}
	if ok, _ := p.Exists(ctx, "parent"); ok {
		t.Error("still there after its removal")
	}
	run("last", "sleep 60")
	p.Close()
	code("last", 137)
	if _, err := p.Start(ctx, RunSpec{Name: "late", Command: []string{"true"}}); err == nil {
		t.Error("started after Close")
	}
}
