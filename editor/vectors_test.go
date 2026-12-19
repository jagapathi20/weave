package editor

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"testing"
)

// Conformance vectors: scripted single-user sessions with the expected text
// after every step. They exist so that a port of the editor to another
// language (the JavaScript client) can prove it behaves identically:
// replay each scenario on a fresh editor and compare the text after each step.
//
// Regenerate (only when the intended behaviour changes):
//
//	UPDATE_VECTORS=1 go test ./editor -run TestConformanceVectors
type vectorStep struct {
	Do    string `json:"do"` // insert | delete | undo | redo | beginGroup | endGroup
	Index int    `json:"index,omitempty"`
	Char  string `json:"char,omitempty"` // for insert: one character
	Text  string `json:"text"`           // the document text AFTER this step
}

type vectorScenario struct {
	Name  string       `json:"name"`
	Steps []vectorStep `json:"steps"`
}

type vectorFile struct {
	Description string           `json:"description"`
	Scenarios   []vectorScenario `json:"scenarios"`
}

func play(t *testing.T, e *Editor, st *vectorStep) {
	t.Helper()
	var err error
	switch st.Do {
	case "insert":
		_, err = e.Insert(st.Index, []rune(st.Char)[0])
	case "delete":
		_, err = e.Delete(st.Index)
	case "undo":
		_, err = e.Undo()
	case "redo":
		_, err = e.Redo()
	case "beginGroup":
		e.BeginGroup()
	case "endGroup":
		e.EndGroup()
	default:
		t.Fatalf("unknown step %q", st.Do)
	}
	if err != nil {
		t.Fatalf("%s: %v", st.Do, err)
	}
}

func ins(i int, c string) vectorStep { return vectorStep{Do: "insert", Index: i, Char: c} }
func del(i int) vectorStep           { return vectorStep{Do: "delete", Index: i} }

func typing(index int, s string) []vectorStep {
	var out []vectorStep
	for i, r := range []rune(s) {
		out = append(out, ins(index+i, string(r)))
	}
	return out
}

func handWritten() []vectorScenario {
	u, r := vectorStep{Do: "undo"}, vectorStep{Do: "redo"}
	bg, eg := vectorStep{Do: "beginGroup"}, vectorStep{Do: "endGroup"}
	cat := func(parts ...[]vectorStep) []vectorStep {
		var out []vectorStep
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	one := func(s ...vectorStep) []vectorStep { return s }

	return []vectorScenario{
		{"undo and redo typing", cat(typing(0, "abc"), one(u, u, u, u, r, r, r, r))},
		{"undo a delete restores the character in place", cat(typing(0, "hello"), one(del(1), u, r, u))},
		{"history follows a character that was deleted and restored", one(ins(0, "b"), del(0), u, u, r, r, u)},
		{"restore is exact when text was typed after the anchor", cat(typing(0, "CT"), one(ins(1, "X"), del(2), u))},
		{"a fresh edit clears redo but keeps undo", cat(typing(0, "ab"), one(u, ins(1, "X"), r, u, u))},
		{"a group typed as a word is one undo step", cat(one(bg), typing(0, "hello"), one(eg, ins(5, "!"), u, u, r, r))},
		{"a deleted selection comes back in order", cat(typing(0, "say hello world"), one(bg, del(4), del(4), del(4), del(4), del(4), eg, u, r, u))},
		{"undo everything then redo everything", cat(typing(0, "hello world"), one(del(5)), typing(5, ", big"), one(del(0), u, u, u, u, u, u, u, u, u, u, u, u, u, u, u, u, u, u, r, r, r, r, r, r, r, r, r, r, r, r, r, r, r, r, r, r))},
		{"multi-byte characters", cat(typing(0, "héllo 世界"), one(del(1), del(5), u, u, r, r))},
		{"undo and redo with nothing to do", one(u, r, ins(0, "x"), r, u, u, r, r)},
	}
}

func randomScenario(seed int64) vectorScenario {
	rng := rand.New(rand.NewSource(seed))
	letters := []rune("abcdefgh éü世")
	length := 0
	var steps []vectorStep
	inGroup := false
	for i := 0; i < 40; i++ {
		switch r := rng.Intn(100); {
		case r < 40:
			steps = append(steps, ins(rng.Intn(length+1), string(letters[rng.Intn(len(letters))])))
			length++
		case r < 58:
			if length > 0 {
				steps = append(steps, del(rng.Intn(length)))
				length--
			}
		case r < 78:
			steps = append(steps, vectorStep{Do: "undo"})
		case r < 92:
			steps = append(steps, vectorStep{Do: "redo"})
		default:
			if inGroup {
				steps = append(steps, vectorStep{Do: "endGroup"})
			} else {
				steps = append(steps, vectorStep{Do: "beginGroup"})
			}
			inGroup = !inGroup
		}
		// undo/redo change the length in ways the generator cannot know; it
		// recomputes by replaying below, so the indexes it picks must stay valid:
		// replay the prefix to learn the true length.
		e := New("a")
		for k := range steps {
			s := steps[k]
			switch s.Do {
			case "insert":
				e.Insert(s.Index, []rune(s.Char)[0])
			case "delete":
				e.Delete(s.Index)
			case "undo":
				e.Undo()
			case "redo":
				e.Redo()
			case "beginGroup":
				e.BeginGroup()
			case "endGroup":
				e.EndGroup()
			}
		}
		length = len([]rune(e.Text()))
	}
	if inGroup {
		steps = append(steps, vectorStep{Do: "endGroup"})
	}
	return vectorScenario{Name: fmt.Sprintf("random session, seed %d", seed), Steps: steps}
}

func fillExpected(t *testing.T, sc *vectorScenario) {
	t.Helper()
	e := New("a")
	for i := range sc.Steps {
		play(t, e, &sc.Steps[i])
		sc.Steps[i].Text = e.Text()
	}
}

const vectorPath = "testdata/vectors.json"

func TestConformanceVectors(t *testing.T) {
	if os.Getenv("UPDATE_VECTORS") != "" {
		f := vectorFile{Description: "Single-user editor sessions. Replay each scenario's steps on a fresh editor and compare the document text after every step. 'undo'/'redo' with nothing to do leave the text unchanged. Indexes are visible-character positions (not bytes)."}
		f.Scenarios = handWritten()
		for seed := int64(1); seed <= 60; seed++ {
			f.Scenarios = append(f.Scenarios, randomScenario(seed))
		}
		for i := range f.Scenarios {
			fillExpected(t, &f.Scenarios[i])
		}
		data, _ := json.MarshalIndent(f, "", " ")
		if err := os.WriteFile(vectorPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %d scenarios", len(f.Scenarios))
		return
	}

	data, err := os.ReadFile(vectorPath)
	if err != nil {
		t.Fatalf("%v (generate with UPDATE_VECTORS=1)", err)
	}
	var f vectorFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Scenarios) < 50 {
		t.Fatalf("only %d scenarios", len(f.Scenarios))
	}
	for _, sc := range f.Scenarios {
		e := New("a")
		for i := range sc.Steps {
			st := sc.Steps[i]
			play(t, e, &st)
			if e.Text() != st.Text {
				t.Fatalf("%s, step %d (%s): text %q, want %q", sc.Name, i, st.Do, e.Text(), st.Text)
			}
		}
		checkEditor(t, e, sc.Name)
	}
}
