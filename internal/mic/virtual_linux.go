//go:build linux

package mic

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go-audio-sharer/internal/audio"
	"go-audio-sharer/internal/udpstream"
)

const (
	VirtualSinkName   = "audio_sharer_mic_sink"
	VirtualSinkDesc   = "Audio Sharer Mic Internal"
	VirtualSourceName = "audio_sharer_mic"
	VirtualSourceDesc = "Audio Sharer Mic"

	defaultStopDebounce = 500 * time.Millisecond
	fallbackPollPeriod  = 30 * time.Second
	pactlTimeout        = 3 * time.Second
	resyncStaleLimit    = 5
	micAudioQueueSize   = 32
	playerInitRetryWait = 1 * time.Second
)

type micAudioPacket struct {
	seq   uint32
	epoch uint16
	f     udpstream.Format
	pcm   []byte
}

// VirtualMic manages a user-space PipeWire/PulseAudio virtual microphone
// ("Audio Sharer Mic") on Linux, monitors when client applications actively
// record from it, and plays incoming reverse-mic PCM into the backing null sink.
type VirtualMic struct {
	nullSinkModID string
	remapSrcModID string
	sinkDesc      string

	onDemandChange func(active bool)
	stopDebounce   time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once

	activeFlag   atomic.Bool
	audioCh      chan micAudioPacket
	stopPlayerCh chan struct{}
}

// NewVirtualMic creates the PipeWire/PulseAudio virtual microphone modules and
// starts monitoring for recording clients. Call Close() on shutdown to unload
// the modules cleanly.
func NewVirtualMic(onDemandChange func(active bool)) (*VirtualMic, error) {
	if _, err := exec.LookPath("pactl"); err != nil {
		return nil, fmt.Errorf("pactl not found (required for -virtual-mic): %w", err)
	}

	cleanupStaleVirtualMicModules()

	prevDefaultSink, _ := runPactl(context.Background(), "get-default-sink")
	prevDefaultSource, _ := runPactl(context.Background(), "get-default-source")

	sinkModID, sinkDesc, err := loadNullSinkModule()
	if err != nil {
		return nil, err
	}
	srcModID, err := loadRemapSourceModule()
	if err != nil {
		unloadModule(sinkModID)
		restoreAudioDefaults(prevDefaultSink, prevDefaultSource)
		return nil, err
	}

	// WirePlumber / PipeWire may auto-switch the system default sink or source
	// to newly loaded virtual modules. Restore the previous defaults right away
	// (and once more after a short settle delay) so music never routes into
	// "Audio Sharer Mic Internal" and loops back into the virtual microphone.
	restoreAudioDefaults(prevDefaultSink, prevDefaultSource)

	log.Printf("Virtual microphone created: %q (sink_mod=%s source_mod=%s)", VirtualSourceDesc, sinkModID, srcModID)

	ctx, cancel := context.WithCancel(context.Background())
	vm := &VirtualMic{
		nullSinkModID:  sinkModID,
		remapSrcModID:  srcModID,
		sinkDesc:       sinkDesc,
		onDemandChange: onDemandChange,
		stopDebounce:   defaultStopDebounce,
		ctx:            ctx,
		cancel:         cancel,
		audioCh:        make(chan micAudioPacket, micAudioQueueSize),
		stopPlayerCh:   make(chan struct{}, 1),
	}

	vm.wg.Add(3)
	go func() {
		defer vm.wg.Done()
		timer := time.NewTimer(200 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-vm.ctx.Done():
			return
		case <-timer.C:
			restoreAudioDefaultsIfHijacked(prevDefaultSink, prevDefaultSource)
		}
	}()
	go vm.audioWorker()
	go vm.watchLoop()
	return vm, nil
}

func runPactl(ctx context.Context, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, pactlTimeout)
	defer cancel()
	out, err := exec.CommandContext(cctx, "pactl", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func cleanupStaleVirtualMicModules() {
	out, err := runPactl(context.Background(), "list", "short", "modules")
	if err != nil {
		return
	}
	var remapIDs, sinkIDs []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) < 3 {
			continue
		}
		id, mod, args := strings.TrimSpace(fields[0]), strings.TrimSpace(fields[1]), fields[2]
		if mod == "module-remap-source" && strings.Contains(args, "source_name="+VirtualSourceName) {
			remapIDs = append(remapIDs, id)
		} else if mod == "module-null-sink" && strings.Contains(args, "sink_name="+VirtualSinkName) {
			sinkIDs = append(sinkIDs, id)
		}
	}
	for _, id := range remapIDs {
		unloadModule(id)
	}
	for _, id := range sinkIDs {
		unloadModule(id)
	}
}

func restoreAudioDefaults(prevSink, prevSource string) {
	if prevSink != "" && prevSink != VirtualSinkName {
		_, _ = runPactl(context.Background(), "set-default-sink", prevSink)
	}
	if prevSource != "" && prevSource != VirtualSourceName && prevSource != VirtualSinkName+".monitor" {
		_, _ = runPactl(context.Background(), "set-default-source", prevSource)
	}
}

func restoreAudioDefaultsIfHijacked(prevSink, prevSource string) {
	if prevSink != "" && prevSink != VirtualSinkName {
		if cur, err := runPactl(context.Background(), "get-default-sink"); err == nil && cur == VirtualSinkName {
			_, _ = runPactl(context.Background(), "set-default-sink", prevSink)
		}
	}
	if prevSource != "" && prevSource != VirtualSourceName && prevSource != VirtualSinkName+".monitor" {
		if cur, err := runPactl(context.Background(), "get-default-source"); err == nil && (cur == VirtualSourceName || cur == VirtualSinkName+".monitor") {
			_, _ = runPactl(context.Background(), "set-default-source", prevSource)
		}
	}
}

func loadNullSinkModule() (modID string, desc string, err error) {
	desc = VirtualSinkDesc
	out, err := runPactl(context.Background(),
		"load-module", "module-null-sink",
		"sink_name="+VirtualSinkName,
		fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
		fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
		fmt.Sprintf(`sink_properties='device.description="%s" priority.session=0 priority.driver=0 node.virtual=true'`, VirtualSinkDesc),
	)
	if err != nil {
		out, err = runPactl(context.Background(),
			"load-module", "module-null-sink",
			"sink_name="+VirtualSinkName,
			fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
			fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
			fmt.Sprintf(`sink_properties='device.description="%s"'`, VirtualSinkDesc),
		)
	}
	if err != nil {
		// Fallback without spaces for older PulseAudio modarg parsers.
		desc = strings.ReplaceAll(VirtualSinkDesc, " ", "_")
		out, err = runPactl(context.Background(),
			"load-module", "module-null-sink",
			"sink_name="+VirtualSinkName,
			fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
			fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
			"sink_properties=device.description="+desc,
		)
		if err != nil {
			return "", "", fmt.Errorf("load virtual mic null sink: %w (%s)", err, out)
		}
	}
	if _, convErr := strconv.Atoi(out); convErr != nil {
		return "", "", fmt.Errorf("unexpected pactl module id %q for null sink", out)
	}
	return out, desc, nil
}

func loadRemapSourceModule() (string, error) {
	out, err := runPactl(context.Background(),
		"load-module", "module-remap-source",
		"master="+VirtualSinkName+".monitor",
		"source_name="+VirtualSourceName,
		fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
		fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
		fmt.Sprintf(`source_properties='device.description="%s" priority.session=0 priority.driver=0'`, VirtualSourceDesc),
	)
	if err != nil {
		out, err = runPactl(context.Background(),
			"load-module", "module-remap-source",
			"master="+VirtualSinkName+".monitor",
			"source_name="+VirtualSourceName,
			fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
			fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
			fmt.Sprintf(`source_properties='device.description="%s"'`, VirtualSourceDesc),
		)
	}
	if err != nil {
		fallbackDesc := strings.ReplaceAll(VirtualSourceDesc, " ", "_")
		out, err = runPactl(context.Background(),
			"load-module", "module-remap-source",
			"master="+VirtualSinkName+".monitor",
			"source_name="+VirtualSourceName,
			fmt.Sprintf("rate=%d", audio.DefaultMicSampleRate),
			fmt.Sprintf("channels=%d", audio.DefaultMicChannels),
			"source_properties=device.description="+fallbackDesc,
		)
		if err != nil {
			return "", fmt.Errorf("load virtual mic remap source: %w (%s)", err, out)
		}
	}
	if _, convErr := strconv.Atoi(out); convErr != nil {
		return "", fmt.Errorf("unexpected pactl module id %q for remap source", out)
	}
	return out, nil
}

func unloadModule(id string) {
	if id == "" {
		return
	}
	_, _ = runPactl(context.Background(), "unload-module", id)
}

func (v *VirtualMic) probeActive() bool {
	sources, err := runPactl(v.ctx, "list", "short", "sources")
	if err != nil {
		return false
	}
	outputs, err := runPactl(v.ctx, "list", "source-outputs")
	if err != nil {
		return false
	}
	return hasActiveRecorder(sources, outputs, VirtualSourceName)
}

// hasActiveRecorder reports whether any non-corked, non-monitor recording
// client is currently capturing from targetSourceName.
func hasActiveRecorder(sourcesShort, sourceOutputs, targetSourceName string) bool {
	targetID := ""
	for _, line := range strings.Split(sourcesShort, "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) >= 2 && strings.TrimSpace(fields[1]) == targetSourceName {
			targetID = strings.TrimSpace(fields[0])
			break
		}
	}
	if targetID == "" {
		return false
	}

	blocks := splitByPrefix(sourceOutputs, "Source Output #")
	for _, blk := range blocks {
		if sourceOutputMatchesTarget(blk, targetID, targetSourceName) {
			return true
		}
	}
	return false
}

func splitByPrefix(text, prefix string) []string {
	var blocks []string
	var cur strings.Builder
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, prefix) {
			if cur.Len() > 0 {
				blocks = append(blocks, cur.String())
				cur.Reset()
			}
		}
		if cur.Len() > 0 || strings.HasPrefix(line, prefix) {
			cur.WriteString(line)
			cur.WriteByte('\n')
		}
	}
	if cur.Len() > 0 {
		blocks = append(blocks, cur.String())
	}
	return blocks
}

func sourceOutputMatchesTarget(block, targetID, targetName string) bool {
	var (
		sourceMatch   bool
		corked        bool
		inProps       bool
		mediaName     string
		streamMonitor string
	)

	for _, rawLine := range strings.Split(block, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if line == "Properties:" {
			inProps = true
			continue
		}
		if !inProps {
			if val, ok := strings.CutPrefix(line, "Source:"); ok {
				val = strings.TrimSpace(val)
				if val == targetID || val == targetName {
					sourceMatch = true
				}
			} else if val, ok := strings.CutPrefix(line, "Corked:"); ok {
				corked = strings.EqualFold(strings.TrimSpace(val), "yes")
			}
			continue
		}

		// Properties section: key = "value"
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"`)
		switch k {
		case "media.name":
			mediaName = v
		case "stream.monitor":
			streamMonitor = v
		}
	}

	if !sourceMatch || corked {
		return false
	}
	// Ignore desktop volume applet / pavucontrol VU peak meters.
	if strings.EqualFold(mediaName, "peak detect") || strings.EqualFold(streamMonitor, "true") {
		return false
	}
	return true
}

func (v *VirtualMic) watchLoop() {
	defer v.wg.Done()

	eventsCh := make(chan struct{}, 1)
	v.wg.Add(1)
	go func() {
		defer v.wg.Done()
		v.subscribeLoop(eventsCh)
	}()

	runDemandWatcher(v.ctx, eventsCh, fallbackPollPeriod, v.stopDebounce, v.probeActive, v.applyDemand)
}

func (v *VirtualMic) subscribeLoop(eventsCh chan<- struct{}) {
	for {
		if v.ctx.Err() != nil {
			return
		}
		cmd := exec.CommandContext(v.ctx, "pactl", "subscribe")
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			select {
			case <-v.ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		if err := cmd.Start(); err != nil {
			select {
			case <-v.ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}

		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "source-output") || strings.Contains(line, "on source") {
				select {
				case eventsCh <- struct{}{}:
				default:
				}
			}
		}
		_ = cmd.Wait()

		select {
		case <-v.ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// runDemandWatcher reconciles probed recording activity with a stop debounce so
// brief app reopens do not flap remote Bluetooth headset profiles.
func runDemandWatcher(
	ctx context.Context,
	eventsCh <-chan struct{},
	pollPeriod time.Duration,
	stopDebounce time.Duration,
	probe func() bool,
	onChange func(active bool),
) {
	var (
		reportedActive bool
		debounceTimer  *time.Timer
		debounceC      <-chan time.Time
	)

	stopTimer := func() {
		if debounceTimer != nil {
			if !debounceTimer.Stop() {
				select {
				case <-debounceTimer.C:
				default:
				}
			}
			debounceTimer = nil
			debounceC = nil
		}
	}

	evaluate := func() {
		nowActive := probe()
		if nowActive {
			stopTimer()
			if !reportedActive {
				reportedActive = true
				onChange(true)
			}
			return
		}
		if reportedActive && debounceTimer == nil {
			if stopDebounce <= 0 {
				reportedActive = false
				onChange(false)
			} else {
				debounceTimer = time.NewTimer(stopDebounce)
				debounceC = debounceTimer.C
			}
		}
	}

	// Check immediately on startup.
	evaluate()

	ticker := time.NewTicker(pollPeriod)
	defer ticker.Stop()
	defer stopTimer()

	for {
		select {
		case <-ctx.Done():
			if reportedActive {
				reportedActive = false
				onChange(false)
			}
			return
		case <-eventsCh:
			evaluate()
		case <-ticker.C:
			evaluate()
		case <-debounceC:
			debounceTimer = nil
			debounceC = nil
			if !probe() && reportedActive {
				reportedActive = false
				onChange(false)
			}
		}
	}
}

func (v *VirtualMic) applyDemand(active bool) {
	v.activeFlag.Store(active)
	if !active && v.stopPlayerCh != nil {
		select {
		case v.stopPlayerCh <- struct{}{}:
		default:
		}
	}

	if active {
		log.Printf("Virtual microphone %q active (recording client detected)", VirtualSourceDesc)
	} else {
		log.Printf("Virtual microphone %q idle (no recording clients)", VirtualSourceDesc)
	}
	if v.onDemandChange != nil {
		v.onDemandChange(active)
	}
}

// WriteAudio enqueues incoming reverse-mic PCM packets for asynchronous
// playback into the virtual mic null sink without blocking the UDP read loop.
func (v *VirtualMic) WriteAudio(seq uint32, epoch uint16, f udpstream.Format, pcm []byte) {
	if v == nil || len(pcm) == 0 || !f.Valid() || !v.activeFlag.Load() {
		return
	}
	pkt := micAudioPacket{
		seq:   seq,
		epoch: epoch,
		f:     f,
		pcm:   append([]byte(nil), pcm...),
	}
	select {
	case v.audioCh <- pkt:
	default:
		// Drop oldest queued packet to stay on live mic audio.
		select {
		case <-v.audioCh:
		default:
		}
		select {
		case v.audioCh <- pkt:
		default:
		}
	}
}

func (v *VirtualMic) audioWorker() {
	defer v.wg.Done()

	var (
		player        *audio.Player
		playerFmt     udpstream.Format
		hasSeq        bool
		lastSeq       uint32
		lastEpoch     uint16
		staleRun      int
		lastStaleSeq  uint32
		nextInitRetry time.Time
	)

	closePlayer := func() {
		if player != nil {
			player.Close()
			player = nil
		}
		hasSeq = false
		staleRun = 0
		nextInitRetry = time.Time{}
	}
	defer closePlayer()

	drainQueue := func() {
		for {
			select {
			case <-v.audioCh:
			default:
				return
			}
		}
	}

	for {
		select {
		case <-v.ctx.Done():
			return
		case <-v.stopPlayerCh:
			if !v.activeFlag.Load() {
				closePlayer()
				drainQueue()
			}
		case pkt := <-v.audioCh:
			if !v.activeFlag.Load() {
				closePlayer()
				continue
			}

			// Sequence dedup and epoch resync.
			if hasSeq && pkt.epoch != lastEpoch {
				hasSeq = false
				staleRun = 0
			}
			if hasSeq {
				diff := int32(pkt.seq - lastSeq)
				if diff <= 0 {
					if staleRun > 0 && int32(pkt.seq-lastStaleSeq) > 0 {
						staleRun++
					} else {
						staleRun = 1
					}
					lastStaleSeq = pkt.seq
					if staleRun < resyncStaleLimit {
						continue
					}
					staleRun = 0
				} else {
					staleRun = 0
				}
			}
			hasSeq = true
			lastSeq = pkt.seq
			lastEpoch = pkt.epoch

			if player == nil || playerFmt != pkt.f {
				if player != nil {
					player.Close()
					player = nil
				}
				if !nextInitRetry.IsZero() && time.Now().Before(nextInitRetry) {
					continue
				}
				p, err := audio.NewPlayer(audio.Config{
					SampleRate:    pkt.f.SampleRate,
					Channels:      pkt.f.Channels,
					BitsPerSample: pkt.f.BitsPerSample,
					BufferMs:      20,
					Device:        v.sinkDesc,
					StrictDevice:  true,
				})
				if err != nil {
					log.Printf("Virtual mic player init error: %v", err)
					nextInitRetry = time.Now().Add(playerInitRetryWait)
					continue
				}
				if err := p.Start(); err != nil {
					log.Printf("Virtual mic player start error: %v", err)
					p.Close()
					nextInitRetry = time.Now().Add(playerInitRetryWait)
					continue
				}
				player = p
				playerFmt = pkt.f
				nextInitRetry = time.Time{}
			}

			_ = player.Write(pkt.pcm)
		}
	}
}

// Close stops monitoring, closes the virtual mic player, and unloads the
// PipeWire/PulseAudio virtual microphone modules.
func (v *VirtualMic) Close() {
	if v == nil {
		return
	}
	v.once.Do(func() {
		v.activeFlag.Store(false)
		v.cancel()
		v.wg.Wait()

		unloadModule(v.remapSrcModID)
		unloadModule(v.nullSinkModID)
		log.Printf("Virtual microphone %q unloaded", VirtualSourceDesc)
	})
}
