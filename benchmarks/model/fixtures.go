package model

import (
	"fmt"
	"strings"
)

// Article is the large fixture: nested maps, lists, sets and scalar attributes.
type Article struct {
	ID              string `dynamo:"ID,hash"`
	AuthorID        string
	Title           string
	Summary         string
	Slug            string
	Format          string
	Locale          string
	Status          string
	CanonicalURL    string
	ReadScore       float64
	TotalScore      float64
	ShareRate       float64
	Published       bool
	Featured        bool
	CreatedAt       int64
	UpdatedAt       int64
	Version         int
	Priority        int
	RevisionCap     int
	Sections        map[string][]Section
	RegionScores    map[string]float64
	EditorScores    map[string]map[string]float64
	Regions         []string `dynamo:",set"`
	Topics          []string
	Languages       []string
	RelatedArticles []string
	AllowedEditors  []string
	ReadMilestones  []int
}

// Section is one localized block of an article.
type Section struct {
	ID       string
	Name     string
	Heading  string
	Body     string
	ImageURL string
	VideoURL string
	LinkURL  string
	Width    int
	Height   int
	Duration int
	Weight   float64
	Visible  bool
}

// Account is the small fixture: binary attributes and optional fields.
type Account struct {
	ID                   string `dynamo:"ID,hash"`
	OrganizationID       string
	ExternalID           string
	Email                string
	DisplayName          string
	Region               string
	Language             string
	DeviceModel          string
	OperatingSystem      string
	DeviceID             string
	PushToken            string
	UserAgent            string
	ReferrerURL          string
	ProfileDescription   string
	PasswordHash         []byte
	AccessCredential     []byte
	RefreshCredential    []byte
	CredentialSalt       []byte
	PhoneNumber          *string `dynamo:",omitempty"`
	InviteCode           *string `dynamo:",omitempty"`
	LastLoginAt          *int64  `dynamo:",omitempty"`
	NewsletterOptIn      *bool   `dynamo:",omitempty"`
	DeletedAt            *int64  `dynamo:",omitempty"`
	CreatedAt            int64
	UpdatedAt            int64
	SessionCount         int
	CreditBalance        float64
	Verified             bool
	Interests            []string `dynamo:",set"`
	Bookmarks            []string
	NotificationChannels []string
}

// NewArticle returns a deterministic fixture with a fixed-width unique ID.
// Only identifiers depend on i, so encoded sizes stay the same across rows.
func NewArticle(i int) Article {
	id := fmt.Sprintf("article-%016x", uint64(i))
	regions := []string{"US", "CA", "GB", "DE", "FR", "ES", "IT", "AU", "NZ", "JP", "KR", "BR", "MX", "IN", "NL", "SE", "NO", "DK", "FI", "AT"}
	article := Article{
		ID: id, AuthorID: "author-00000000000000000042", Title: "A Field Guide to Mountain Lakes",
		Summary: strings.Repeat("Walk quiet trails, find hidden lakes, and learn the plants along the way. ", 5),
		Slug:    "field-guide-to-mountain-lakes", Format: "longform", Locale: "en", Status: "published",
		CanonicalURL: "https://blog.example.com/articles?article=" + id + "&editor={editor_id}&section={section_id}",
		ReadScore:    1250.75, TotalScore: 75000.50, ShareRate: 0.0375, Published: true, Featured: true,
		CreatedAt: 1735689600, UpdatedAt: 1735776000, Version: 7, Priority: 3, RevisionCap: 12,
		Sections: make(map[string][]Section, 6), RegionScores: make(map[string]float64, len(regions)),
		EditorScores: make(map[string]map[string]float64, 16), Regions: regions,
		Topics:         []string{"travel", "nature", "hiking", "lakes", "guides"},
		Languages:      []string{"en", "de", "fr", "es", "it", "ja"},
		ReadMilestones: []int{5, 10, 20, 40, 80, 160},
	}
	for _, locale := range article.Languages {
		sections := make([]Section, 3)
		for j := range sections {
			sectionID := fmt.Sprintf("%s-%s-%02d", id, locale, j)
			sections[j] = Section{
				ID: sectionID, Name: "Mountain lakes " + locale + " wide photo essay",
				Heading:  "Finding the quiet lake past the ridge",
				Body:     "Start early, follow the stream up the valley, and stop at the old stone bridge to watch the light move across the water before the day crowds arrive at noon.",
				ImageURL: "https://cdn.example.com/articles/" + sectionID + "/landscape-1920x1080.webp?version=00000007&quality=high",
				VideoURL: "https://cdn.example.com/articles/" + sectionID + "/walkthrough-1920x1080.mp4?version=00000007&codec=h264",
				LinkURL:  "https://maps.example.com/places/details?id=example.mountain.lakes.guide&ref=" + sectionID,
				Width:    1920, Height: 1080, Duration: 30, Weight: 1.25, Visible: true,
			}
		}
		article.Sections[locale] = sections
	}
	for _, region := range regions {
		article.RegionScores[region] = 2.75
	}
	for j := range 16 {
		editor := fmt.Sprintf("editor-%016x", j)
		scores := make(map[string]float64, 8)
		for _, region := range regions[:8] {
			scores[region] = 3.125
		}
		article.EditorScores[editor] = scores
		article.AllowedEditors = append(article.AllowedEditors, editor)
		article.RelatedArticles = append(article.RelatedArticles, fmt.Sprintf("example.related.article%02d", j))
	}
	return article
}

// NewAccount returns a fixture with independently allocated binary values.
// The credential bytes are synthetic and authenticate nothing.
func NewAccount(i int) Account {
	id := fmt.Sprintf("account-%016x", uint64(i))
	phone, invite := "+15550100200", "friend-"+id
	lastLogin, optIn := int64(1735776000), true
	account := Account{
		ID: id, OrganizationID: "organization-000000000042", ExternalID: "external-" + id,
		Email: id + "@example.com", DisplayName: "Trail Walker " + id,
		Region: "US", Language: "en", DeviceModel: "Example Phone 9 Pro", OperatingSystem: "Android 15",
		DeviceID:           fmt.Sprintf("00000000-0000-4000-8000-%016x", uint64(i)),
		PushToken:          strings.Repeat("synthetic-push-token-", 8),
		UserAgent:          "Mozilla/5.0 (Linux; Android 15; Example 9 Pro) AppleWebKit/537.36 Chrome/131.0.0.0 Mobile Safari/537.36",
		ReferrerURL:        "https://blog.example.com/welcome?account=" + id + "&organization=organization-000000000042&ref=article-0000000000000042",
		ProfileDescription: strings.Repeat("Enjoys long walks, mountain lakes, field guides, and quiet trails with friends. ", 5),
		PasswordHash:       []byte(strings.Repeat("synthetic-hash-01", 4)),
		AccessCredential:   []byte(strings.Repeat("synthetic-access-", 32)),
		RefreshCredential:  []byte(strings.Repeat("synthetic-refresh-token-", 24)),
		CredentialSalt:     []byte("synthetic-salt-000000000000000001"),
		PhoneNumber:        &phone, InviteCode: &invite, LastLoginAt: &lastLogin, NewsletterOptIn: &optIn,
		CreatedAt: 1735689600, UpdatedAt: 1735776000, SessionCount: 42, CreditBalance: 123.75, Verified: true,
		Interests:            []string{"hiking", "lakes", "photography", "camping", "maps"},
		NotificationChannels: []string{"push", "email", "in-app"},
	}
	for j := range 8 {
		account.Bookmarks = append(account.Bookmarks, fmt.Sprintf("example.bookmarked.article%02d", j))
	}
	return account
}
