package bookoverflow_test

import (
	"net/http"
	"testing"

	"github.com/deployagram/deployagram-go-bookoverflow-gotest-gock-sarama-demo/bookoverflow"
	"github.com/deployagram/deployagram-go-bookoverflow-gotest-gock-sarama-demo/internal/registry"
	gocklib "github.com/h2non/gock"
)

// topicBase is Deployagram's qualified name for the cross-org topic BookOverflow writes to.
const topicBase = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"

// classicBooksURL is where BookOverflow asks ClassicBooks for a book. gock answers it.
const classicBooksURL = "http://classicbooks.test:8080"

// testClient calls BookOverflow from the test. It keeps the original transport, so gock does not intercept it.
var testClient = &http.Client{Transport: http.DefaultTransport}

var refactoring = bookoverflow.BookSuggestion{
	Name:    "Refactoring",
	Edition: "1st",
	Format:  "paperback",
	Authors: []string{"Fowler Martin", "Beck Kent"},
}

var expectedSuggestion = bookoverflow.SuggestionMessage{
	Email:      "vitest@nodejs.com",
	Suggestion: refactoring,
}

// givenClassicBooksAnswers stubs ClassicBooks' random-book endpoint with book. Calls the stub does not match
// are not answered: the application calls ClassicBooks only through this stub.
func givenClassicBooksAnswers(t *testing.T, book bookoverflow.BookSuggestion) {
	t.Helper()
	gocklib.Intercept()
	t.Cleanup(gocklib.Off)
	gocklib.New(classicBooksURL).Get("/ClassicBooks/random").Persist().Reply(http.StatusOK).JSON(book)
}

func schemaRegistry() *registry.Client {
	return registry.New(registryURL)
}
