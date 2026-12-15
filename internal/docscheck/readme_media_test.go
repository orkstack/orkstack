package docscheck

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The README shows its diagrams and recordings as <picture> elements, so
// GitHub serves the light or the dark file by the reader's colour scheme.

var (
	pictureRE   = regexp.MustCompile(`(?s)<picture>(.*?)</picture>`)
	darkSrcRE   = regexp.MustCompile(`<source media="\(prefers-color-scheme: dark\)" srcset="([^"]+)">`)
	lightImgRE  = regexp.MustCompile(`<img alt="([^"]+)" src="([^"]+)"`)
	readmeMedia = []string{".svg", ".gif", ".webp"}
)

// readmePictures returns each <picture>'s light and dark files and its alt text.
func readmePictures(t *testing.T, readme string) [][3]string {
	t.Helper()
	var out [][3]string
	for _, m := range pictureRE.FindAllStringSubmatch(readme, -1) {
		dark := darkSrcRE.FindStringSubmatch(m[1])
		light := lightImgRE.FindStringSubmatch(m[1])
		if dark == nil || light == nil {
			t.Errorf("a <picture> lacks a dark <source> or a light <img alt src>:\n%s", m[0])
			continue
		}
		out = append(out, [3]string{light[2], dark[1], light[1]})
	}
	return out
}

// websiteMedia are the only remote homes a picture may name: the website's
// published media and logo (a repository of its own serves them). A picture
// test cannot fetch a remote file, so it holds such a picture to its shape
// and its prefix; every other picture is a file of this repository.
var websiteMedia = []string{"https://orkstack.io/media/readme/", "https://orkstack.io/media/", "https://orkstack.io/logo/"}

// remotePicture reports whether f is a URL rather than a repository path.
func remotePicture(f string) bool { return strings.Contains(f, "://") }

// pictureProblems holds every <picture> of the document at path to a light
// file and its -dark twin, an alt text that describes it, and a home: a file
// beside the document in the repository, or one of websiteMedia. It returns
// one line per problem.
func pictureProblems(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return []string{err.Error()}
	}
	doc := filepath.Base(path)
	var problems []string
	matches := pictureRE.FindAllStringSubmatch(string(raw), -1)
	if len(matches) == 0 {
		return []string{doc + " has no <picture>"}
	}
	for _, m := range matches {
		darkM, lightM := darkSrcRE.FindStringSubmatch(m[1]), lightImgRE.FindStringSubmatch(m[1])
		if darkM == nil || lightM == nil {
			problems = append(problems, fmt.Sprintf("%s: a <picture> lacks a dark <source> or a light <img alt src>:\n%s", doc, m[0]))
			continue
		}
		light, dark, alt := lightM[2], darkM[1], lightM[1]
		if want := strings.Replace(light, "-light", "-dark", 1); dark != want || dark == light {
			problems = append(problems, fmt.Sprintf("%s: the dark source of %s is %s, want %s", doc, light, dark, want))
		}
		if len(alt) < 20 {
			problems = append(problems, fmt.Sprintf("%s: %s has alt text %q: describe what it shows", doc, light, alt))
		}
		for _, f := range []string{light, dark} {
			if remotePicture(f) {
				if !slices.ContainsFunc(websiteMedia, func(prefix string) bool { return strings.HasPrefix(f, prefix) }) {
					problems = append(problems, fmt.Sprintf("%s shows %s, which is neither a repository file nor under one of %v", doc, f, websiteMedia))
				}
				continue
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(path), filepath.FromSlash(f))); err != nil {
				problems = append(problems, fmt.Sprintf("%s shows %s, which does not exist", doc, f))
			}
		}
	}
	return problems
}

// TestReadme_EveryPictureHasADarkSourceAndItsFilesExist: every picture in the
// README and the getting-started guide names a light file and its -dark
// twin, both in the repository or both at the website.
func TestReadme_EveryPictureHasADarkSourceAndItsFilesExist(t *testing.T) {
	root := repoRoot(t)
	for _, doc := range []string{"README.md", "docs/GETTING_STARTED.md"} {
		for _, problem := range pictureProblems(filepath.Join(root, filepath.FromSlash(doc))) {
			t.Error(problem)
		}
	}
}

// TestPictures_ChecksBiteOnPlantedText: the picture check refuses a remote
// file off the website's prefixes, a missing repository file, a dark source
// that is not the light file's twin and a short alt text, and accepts the
// website's media and logo.
func TestPictures_ChecksBiteOnPlantedText(t *testing.T) {
	pic := func(dark, light, alt string) string {
		return "<picture>\n  <source media=\"(prefers-color-scheme: dark)\" srcset=\"" + dark + "\">\n  <img alt=\"" + alt + "\" src=\"" + light + "\">\n</picture>\n"
	}
	const alt = "A picture described at some length"
	for _, tc := range []struct {
		name string
		doc  string
		ok   bool
	}{
		{"website media", pic("https://orkstack.io/media/ui-x-dark-2x.webp", "https://orkstack.io/media/ui-x-light-2x.webp", alt), true},
		{"website readme media", pic("https://orkstack.io/media/readme/x-dark.gif", "https://orkstack.io/media/readme/x-light.gif", alt), true},
		{"website logo", pic("https://orkstack.io/logo/m-dark.svg", "https://orkstack.io/logo/m-light.svg", alt), true},
		{"repository file", pic("x-dark.svg", "x-light.svg", alt), true},
		{"another host", pic("https://raw.githubusercontent.com/o/r/x-dark.svg", "https://raw.githubusercontent.com/o/r/x-light.svg", alt), false},
		{"a missing file", pic("y-dark.svg", "y-light.svg", alt), false},
		{"not the twin", pic("https://orkstack.io/media/z-dark.webp", "https://orkstack.io/media/x-light.webp", alt), false},
		{"short alt", pic("x-dark.svg", "x-light.svg", "a mark"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for _, f := range []string{"x-dark.svg", "x-light.svg"} {
				if err := os.WriteFile(filepath.Join(root, f), []byte("<svg/>"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(root, "DOC.md"), []byte(tc.doc), 0o644); err != nil {
				t.Fatal(err)
			}
			problems := pictureProblems(filepath.Join(root, "DOC.md"))
			if (len(problems) == 0) != tc.ok {
				t.Errorf("pictureProblems = %q, want ok = %v", problems, tc.ok)
			}
		})
	}
}

// TestReadme_MediaFitTheBudget: what the README makes every reader download
// stays small. A diagram is at most 64 KiB, an animation 3 MiB, all of them
// together 10 MiB.
func TestReadme_MediaFitTheBudget(t *testing.T) {
	root := repoRoot(t)
	const (
		svgMax       = 64 << 10
		animationMax = 3 << 20
		totalMax     = 10 << 20
	)
	var total int64
	for _, p := range readmePictures(t, readFile(t, filepath.Join(root, "README.md"))) {
		for _, f := range []string{p[0], p[1]} {
			if remotePicture(f) {
				continue // the website's, under its own media budget
			}
			info, err := os.Stat(filepath.Join(root, f))
			if err != nil {
				continue // the picture test names it
			}
			size := info.Size()
			total += size
			limit := int64(animationMax)
			if strings.HasSuffix(f, ".svg") {
				limit = svgMax
			}
			if size > limit {
				t.Errorf("%s is %d bytes, over its %d", f, size, limit)
			}
			ok := false
			for _, ext := range readmeMedia {
				ok = ok || strings.HasSuffix(f, ext)
			}
			if !ok {
				t.Errorf("%s is not one of %v", f, readmeMedia)
			}
		}
	}
	if total > totalMax {
		t.Errorf("the README's media are %d bytes in all, over %d", total, totalMax)
	}
}
