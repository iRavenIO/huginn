package gemini

import (
	"encoding/json"
	"slices"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/xlate"
)

type request struct {
	System     *content       `json:"systemInstruction,omitempty"`
	Contents   []content      `json:"contents"`
	Tools      []tools        `json:"tools,omitempty"`
	ToolConfig map[string]any `json:"toolConfig,omitempty"`
	Generation *generation    `json:"generationConfig,omitempty"`
}

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

type part struct {
	Text      string    `json:"text,omitempty"`
	Inline    *blob     `json:"inlineData,omitempty"`
	File      *file     `json:"fileData,omitempty"`
	Call      *function `json:"functionCall,omitempty"`
	Response  *function `json:"functionResponse,omitempty"`
	Signature string    `json:"thoughtSignature,omitempty"`
}

type blob struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type file struct {
	URI string `json:"fileUri"`
}

type function struct {
	ID       string          `json:"id,omitempty"`
	Name     string          `json:"name"`
	Args     json.RawMessage `json:"args,omitempty"`
	Response json.RawMessage `json:"response,omitempty"`
}

type tools struct {
	Functions []declaration `json:"functionDeclarations"`
}

type declaration struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parametersJsonSchema,omitempty"`
}

type generation struct {
	MaxOutputTokens int64        `json:"maxOutputTokens,omitempty"`
	Temperature     *json.Number `json:"temperature,omitempty"`
	TopP            *json.Number `json:"topP,omitempty"`
	Stop            []string     `json:"stopSequences,omitempty"`
}

var pictures = []string{"image/png", "image/jpeg", "image/webp", "image/heic", "image/heif"}

// fromChat writes a chat as a request of generateContent.
func fromChat(body []byte) ([]byte, error) {
	c, err := xlate.ParseChat(body)
	if err != nil {
		return nil, err
	}
	switch {
	case c.User != "":
		return nil, driver.Unsupported("user")
	case c.OneToolOnly:
		return nil, driver.Unsupported("parallel_tool_calls")
	}
	if c.Effort != "" {
		return nil, driver.Unsupported("reasoning_effort")
	}
	out := request{Contents: []content{}}
	if len(c.System) > 0 {
		out.System = &content{}
		for _, s := range c.System {
			out.System.Parts = append(out.System.Parts, part{Text: s})
		}
	}
	for _, m := range c.Messages {
		if err := out.add(m); err != nil {
			return nil, err
		}
	}
	if len(c.Tools) > 0 {
		var list []declaration
		for _, t := range c.Tools {
			list = append(list, declaration{t.Name, t.Description, t.Parameters})
		}
		out.Tools = []tools{{list}}
	}
	out.ToolConfig = choice(c)
	g := generation{c.MaxTokens, c.Temperature, c.TopP, c.Stop}
	if g.MaxOutputTokens != 0 || g.Temperature != nil || g.TopP != nil || g.Stop != nil {
		out.Generation = &g
	}
	return json.Marshal(out)
}

func choice(c xlate.Chat) map[string]any {
	mode := map[string]string{"auto": "AUTO", "none": "NONE", "required": "ANY", "function": "ANY"}[c.Choice]
	if mode == "" {
		return nil
	}
	config := map[string]any{"mode": mode}
	if c.Choice == "function" {
		config["allowedFunctionNames"] = []string{c.ChoiceName}
	}
	return map[string]any{"functionCallingConfig": config}
}

// add puts one message into the request. Results of tools are one turn of the user, together with what
// the user says after them.
func (r *request) add(m xlate.Message) error {
	role := "user"
	if m.Role == "assistant" {
		role = "model"
	}
	var list []part
	if m.Role == "tool" {
		text := ""
		for _, p := range m.Parts {
			text += p.Text
		}
		// The result must be an object; other text is put into one.
		result := []byte(text)
		if _, err := driver.Parse(result); err != nil {
			result, _ = json.Marshal(map[string]string{"result": text}) // strings only
		}
		list = []part{{Response: &function{ID: m.CallID, Name: m.Name, Response: result}}}
	} else {
		for _, p := range m.Parts {
			switch img := p.Image; {
			case img == nil:
				list = append(list, part{Text: p.Text})
			case img.URL != "":
				list = append(list, part{File: &file{img.URL}})
			case slices.Contains(pictures, img.Type):
				list = append(list, part{Inline: &blob{img.Type, img.Data}})
			default:
				return driver.Unsupported("image_type")
			}
		}
		for i, call := range m.Calls {
			p := part{Call: &function{ID: call.ID, Name: call.Name, Args: call.Arguments}}
			if i == 0 {
				p.Signature = noSignature
			}
			list = append(list, p)
		}
	}
	if n := len(r.Contents); n > 0 && r.Contents[n-1].Role == role {
		r.Contents[n-1].Parts = append(r.Contents[n-1].Parts, list...)
		return nil
	}
	r.Contents = append(r.Contents, content{role, list})
	return nil
}

type embedRequest struct {
	Model   string         `json:"model"`
	Content content        `json:"content"`
	Config  map[string]any `json:"embedContentConfig,omitempty"`
}

// fromEmbeddings writes the door's embeddings as a batch of embed requests.
func fromEmbeddings(body []byte, model string) ([]byte, error) {
	if _, err := driver.Parse(body); err != nil {
		return nil, driver.Invalid("body")
	}
	var f map[string]json.RawMessage
	if json.Unmarshal(body, &f) != nil {
		return nil, driver.Invalid("body")
	}
	var texts []string
	var config map[string]any
	for name, raw := range f {
		switch {
		case name == "model" || string(raw) == "null":
		case name == "input":
			var one string
			if json.Unmarshal(raw, &one) == nil {
				texts = []string{one}
			} else if json.Unmarshal(raw, &texts) != nil {
				return nil, driver.Unsupported("token_input")
			}
		case name == "dimensions":
			config = map[string]any{"outputDimensionality": raw}
		// The layout of base64 is not documented, so only numbers are written.
		case name == "encoding_format" && string(raw) == `"float"`:
		default:
			return nil, driver.Unsupported(name)
		}
	}
	if texts == nil {
		return nil, driver.Invalid("input")
	}
	list := make([]embedRequest, len(texts))
	for i, t := range texts {
		list[i] = embedRequest{"models/" + model, content{Parts: []part{{Text: t}}}, config}
	}
	return json.Marshal(map[string]any{"requests": list})
}
