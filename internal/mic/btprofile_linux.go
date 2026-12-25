//go:build linux

package mic

import (
	"context"
	"log"
	"strings"
	"sync"
)

type btProfile struct {
	Name      string
	Available bool
}

type btCard struct {
	Name          string
	Description   string
	ActiveProfile string
	Profiles      []btProfile
}

type linuxBTProfileSwitcher struct {
	mu           sync.Mutex
	savedCard    string
	savedProfile string
}

func newProfileSwitcher() profileSwitcher {
	return &linuxBTProfileSwitcher{}
}

func isHeadsetProfile(profile string) bool {
	p := strings.ToLower(strings.TrimSpace(profile))
	return strings.HasPrefix(p, "headset-head-unit") || strings.HasPrefix(p, "handsfree")
}

func parseCards(output string) []btCard {
	blocks := splitByPrefix(output, "Card #")
	var cards []btCard
	for _, blk := range blocks {
		var (
			card       btCard
			section    string
			desc       string
			alias      string
			bluezAlias string
		)
		for _, rawLine := range strings.Split(blk, "\n") {
			trimmed := strings.TrimSpace(rawLine)
			if trimmed == "" || strings.HasPrefix(trimmed, "Card #") {
				continue
			}

			// Detect top-level card section headers (exactly one leading tab in
			// pactl output, or <=4 leading spaces when space-indented). Deeper
			// blocks such as "\t\t\tProperties:" inside Ports must not overwrite
			// the card-level section state.
			var isTopLevel bool
			if strings.HasPrefix(rawLine, "\t") {
				isTopLevel = !strings.HasPrefix(rawLine, "\t\t")
			} else {
				indent := len(rawLine) - len(strings.TrimLeft(rawLine, " "))
				isTopLevel = indent <= 4
			}
			if isTopLevel {
				switch {
				case strings.HasPrefix(trimmed, "Name:"):
					card.Name = strings.TrimSpace(strings.TrimPrefix(trimmed, "Name:"))
					section = ""
					continue
				case strings.HasPrefix(trimmed, "Active Profile:"):
					card.ActiveProfile = strings.TrimSpace(strings.TrimPrefix(trimmed, "Active Profile:"))
					section = ""
					continue
				case trimmed == "Properties:":
					section = "properties"
					continue
				case trimmed == "Profiles:":
					section = "profiles"
					continue
				case trimmed == "Ports:":
					section = "ports"
					continue
				default:
					if strings.HasSuffix(trimmed, ":") {
						section = ""
						continue
					}
				}
			}

			switch section {
			case "properties":
				k, v, ok := strings.Cut(trimmed, "=")
				if !ok {
					continue
				}
				k = strings.TrimSpace(k)
				v = strings.Trim(strings.TrimSpace(v), `"`)
				switch k {
				case "device.description":
					desc = v
				case "device.alias":
					alias = v
				case "bluez.alias":
					bluezAlias = v
				}
			case "profiles":
				name, rest, ok := strings.Cut(trimmed, ":")
				if !ok {
					continue
				}
				name = strings.TrimSpace(name)
				if name == "" {
					continue
				}
				avail := !strings.Contains(strings.ToLower(rest), "available: no")
				card.Profiles = append(card.Profiles, btProfile{
					Name:      name,
					Available: avail,
				})
			}
		}

		if !strings.HasPrefix(card.Name, "bluez_card.") {
			continue
		}
		switch {
		case desc != "":
			card.Description = desc
		case alias != "":
			card.Description = alias
		case bluezAlias != "":
			card.Description = bluezAlias
		}
		cards = append(cards, card)
	}
	return cards
}

func selectBTCard(cards []btCard, deviceFilter, defaultSink string) (btCard, bool) {
	if deviceFilter != "" {
		lf := strings.ToLower(deviceFilter)
		for _, c := range cards {
			if c.ActiveProfile == "" || c.ActiveProfile == "off" {
				continue
			}
			ld := strings.ToLower(c.Description)
			ln := strings.ToLower(c.Name)
			if strings.Contains(ld, lf) ||
				(ld != "" && strings.Contains(lf, ld)) ||
				strings.Contains(ln, lf) {
				return c, true
			}
		}
		return btCard{}, false
	}

	// No explicit device filter: only switch a Bluetooth card if the active
	// default playback sink belongs to that Bluetooth card.
	if macPrefix, ok := strings.CutPrefix(strings.TrimSpace(defaultSink), "bluez_output."); ok {
		mac, _, _ := strings.Cut(macPrefix, ".")
		wantCard := "bluez_card." + mac
		for _, c := range cards {
			if c.ActiveProfile == "" || c.ActiveProfile == "off" {
				continue
			}
			if strings.EqualFold(c.Name, wantCard) {
				return c, true
			}
		}
	}
	return btCard{}, false
}

func selectHeadsetProfile(profiles []btProfile) (string, bool) {
	preferred := []string{
		"headset-head-unit-msbc",
		"headset-head-unit",
		"headset-head-unit-cvsd",
	}
	for _, want := range preferred {
		for _, p := range profiles {
			if p.Available && p.Name == want {
				return p.Name, true
			}
		}
	}
	for _, p := range profiles {
		if p.Available && isHeadsetProfile(p.Name) {
			return p.Name, true
		}
	}
	return "", false
}

func (s *linuxBTProfileSwitcher) SwitchToHeadset(ctx context.Context, playbackDeviceFilter string) (bool, string) {
	cardsOut, err := runPactl(ctx, "list", "cards")
	if err != nil {
		return false, ""
	}
	var defaultSink string
	if playbackDeviceFilter == "" {
		defaultSink, _ = runPactl(ctx, "get-default-sink")
	}

	card, ok := selectBTCard(parseCards(cardsOut), playbackDeviceFilter, defaultSink)
	if !ok {
		log.Printf("No matching Bluetooth card found for playback device %q (default_sink=%q)", playbackDeviceFilter, defaultSink)
		return false, ""
	}
	if isHeadsetProfile(card.ActiveProfile) {
		return false, card.Description
	}
	hfpProfile, ok := selectHeadsetProfile(card.Profiles)
	if !ok {
		log.Printf("Bluetooth card %s (%s) has no available headset profile", card.Name, card.Description)
		return false, ""
	}

	if out, err := runPactl(ctx, "set-card-profile", card.Name, hfpProfile); err != nil {
		log.Printf("Failed to switch %s to %s: %v (%s)", card.Name, hfpProfile, err, out)
		return false, ""
	}

	s.mu.Lock()
	s.savedCard = card.Name
	s.savedProfile = card.ActiveProfile
	s.mu.Unlock()

	log.Printf("Switched Bluetooth card %s (%s): %s -> %s", card.Name, card.Description, card.ActiveProfile, hfpProfile)
	return true, card.Description
}

func (s *linuxBTProfileSwitcher) Restore() bool {
	s.mu.Lock()
	card := s.savedCard
	profile := s.savedProfile
	s.savedCard = ""
	s.savedProfile = ""
	s.mu.Unlock()

	if card == "" || profile == "" {
		return false
	}
	if out, err := runPactl(context.Background(), "set-card-profile", card, profile); err != nil {
		log.Printf("Failed to restore Bluetooth card %s to %s: %v (%s)", card, profile, err, out)
		return false
	}
	log.Printf("Restored Bluetooth card %s -> %s", card, profile)
	return true
}
