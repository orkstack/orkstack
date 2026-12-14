package dsl_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	orkstackv1 "github.com/orkstack/orkstack/gen/go/orkstack/v1"
	"github.com/orkstack/orkstack/internal/dsl"
)

func credEnvWorkflow(env map[string]string, with map[string]any) *orkstackv1.Orkflow {
	task := &orkstackv1.Task{
		Id:          "keys",
		Env:         env,
		Credentials: []*orkstackv1.CredentialRef{{Name: "aws", Grant: "deployer"}},
	}
	if with != nil {
		task.With, _ = structpb.NewStruct(with)
	}
	return &orkstackv1.Orkflow{Name: "w", Tasks: []*orkstackv1.Task{task}}
}

func typeOf(typ string) func(string) string {
	return func(string) string { return typ }
}

// TestCredentialEnvWarnings: a task that holds an aws credential and points
// no variable at its files gets one WARNING naming the task, the credential
// and the variables; a variable under the credential's directory, or the
// directory read by the task's own with:, silences it. Never an ERROR.
func TestCredentialEnvWarnings(t *testing.T) {
	for _, tc := range []struct {
		name string
		wf   *orkstackv1.Orkflow
		typ  string
		warn bool
	}{
		{"no env", credEnvWorkflow(nil, nil), "aws", true},
		{"unrelated env", credEnvWorkflow(map[string]string{"AWS_REGION": "eu-west-1"}, nil), "aws", true},
		{"config file", credEnvWorkflow(map[string]string{"AWS_CONFIG_FILE": "/orkstack/credentials/aws/config"}, nil), "aws", false},
		{"shared credentials file", credEnvWorkflow(map[string]string{"AWS_SHARED_CREDENTIALS_FILE": "/orkstack/credentials/aws/credentials"}, nil), "aws", false},
		{"variable points at another credential", credEnvWorkflow(map[string]string{"AWS_CONFIG_FILE": "/orkstack/credentials/other/config"}, nil), "aws", true},
		{"prefix of another name", credEnvWorkflow(map[string]string{"AWS_CONFIG_FILE": "/orkstack/credentials/aws2/config"}, nil), "aws", true},
		{"with reads the directory", credEnvWorkflow(nil, map[string]any{"script": "cat /orkstack/credentials/aws/process.json"}), "aws", false},
		{"with names the bare directory", credEnvWorkflow(nil, map[string]any{"script": "cd /orkstack/credentials/aws && ls"}), "aws", false},
		{"with names a longer name", credEnvWorkflow(nil, map[string]any{"script": "cat /orkstack/credentials/aws2/x"}), "aws", true},
		{"command reads the directory", func() *orkstackv1.Orkflow {
			wf := credEnvWorkflow(nil, nil)
			wf.Tasks[0].Command = []string{"sh", "-c", "cat /orkstack/credentials/aws/credentials"}
			return wf
		}(), "aws", false},
		{"another variable names the directory", credEnvWorkflow(map[string]string{"CREDS_DIR": "/orkstack/credentials/aws"}, nil), "aws", false},
		{"provider with no hint", credEnvWorkflow(nil, nil), "vault", false},
		{"unknown provider", credEnvWorkflow(nil, nil), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issues := dsl.CredentialEnvWarnings(tc.wf, typeOf(tc.typ))
			if !tc.warn {
				if len(issues) != 0 {
					t.Fatalf("issues = %v, want none", issues)
				}
				return
			}
			if len(issues) != 1 {
				t.Fatalf("issues = %v, want one", issues)
			}
			i := issues[0]
			if i.GetSeverity() != orkstackv1.ValidationSeverity_VALIDATION_SEVERITY_WARNING || i.GetField() != "tasks[0].credentials[0]" {
				t.Fatalf("issue = %v", i)
			}
			for _, want := range []string{`"keys"`, `"aws"`, "AWS_CONFIG_FILE=/orkstack/credentials/aws/config", "AWS_SHARED_CREDENTIALS_FILE"} {
				if !strings.Contains(i.GetMessage(), want) {
					t.Errorf("message %q lacks %q", i.GetMessage(), want)
				}
			}
		})
	}
}
