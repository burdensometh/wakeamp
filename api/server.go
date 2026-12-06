package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"wakeamp"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
)

type Server struct {
	service *wakeamp.Service
	mux     *http.ServeMux
	maxBody int64
}

func New(service *wakeamp.Service) *Server {
	s := &Server{service: service, mux: http.NewServeMux(), maxBody: 2 << 20}
	s.routes()
	return s
}
func (s *Server) Handler() http.Handler { return s.logging(s.mux) }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /health", s.health)
	s.mux.HandleFunc("GET /v1/neighbors", s.neighbors)
	s.mux.HandleFunc("GET /v1/links", s.links)
	s.mux.HandleFunc("GET /v1/diff", s.diff)
	s.mux.HandleFunc("GET /v1/statistics", s.statistics)
	s.mux.HandleFunc("GET /v1/links/{id}/explanation", s.explain)
	s.mux.HandleFunc("POST /v1/observations", s.observation)
	s.mux.HandleFunc("POST /v1/frames", s.frame)
	s.mux.HandleFunc("POST /v1/batches", s.batch)
	s.mux.HandleFunc("POST /v1/withdrawals", s.withdraw)
	s.mux.HandleFunc("POST /v1/chassis-rotations", s.declareChassisRotation)
	s.mux.HandleFunc("POST /v1/chassis-rotations/revoke", s.revokeChassisRotation)
	s.mux.HandleFunc("GET /v1/chassis-rotations", s.listChassisRotations)
	s.mux.HandleFunc("POST /v1/clock/advance", s.advance)
	s.mux.HandleFunc("POST /v1/snapshot", s.snapshot)
	s.mux.HandleFunc("GET /v1/verify", s.verify)
	s.mux.HandleFunc("GET /v1/audit", s.audit)
}

type response struct {
	OK         bool   `json:"ok"`
	Generation uint64 `json:"generation,omitempty"`
	Data       any    `json:"data,omitempty"`
	Error      string `json:"error,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, response{OK: false, Error: err.Error()})
}
func decode(w http.ResponseWriter, r *http.Request, max int64, dst any) bool {
	body := http.MaxBytesReader(w, r.Body, max)
	defer body.Close()
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		fail(w, http.StatusBadRequest, err)
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		fail(w, http.StatusBadRequest, errors.New("multiple JSON values"))
		return false
	}
	return true
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: map[string]any{"status": "ready", "links": len(view.Links)}})
}
func (s *Server) neighbors(w http.ResponseWriter, r *http.Request) {
	snap := s.service.Snapshot()
	writeJSON(w, 200, response{OK: true, Generation: snap.Generation, Data: snap})
}
func (s *Server) links(w http.ResponseWriter, r *http.Request) {
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: view})
}
func (s *Server) diff(w http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query().Get("from")
	g, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		fail(w, 400, fmt.Errorf("invalid from generation"))
		return
	}
	changes, err := s.service.Diff(g)
	if err != nil {
		fail(w, 404, err)
		return
	}
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: changes})
}

func (s *Server) statistics(w http.ResponseWriter, r *http.Request) {
	stats := s.service.Statistics()
	writeJSON(w, http.StatusOK, response{
		OK:         true,
		Generation: stats.Neighbors.Generation,
		Data:       stats,
	})
}

func (s *Server) explain(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	explanation, ok := s.service.ExplainLink(id)
	if !ok {
		fail(w, http.StatusNotFound, fmt.Errorf("link %s not found", id))
		return
	}
	view := s.service.View()
	writeJSON(w, http.StatusOK, response{
		OK:         true,
		Generation: view.Generation,
		Data:       explanation,
	})
}

func (s *Server) observation(w http.ResponseWriter, r *http.Request) {
	var o packet.Observation
	if !decode(w, r, s.maxBody, &o) {
		return
	}
	res, err := s.service.ApplyObservation(o)
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 201, response{OK: true, Generation: res.Generation, Data: res})
}

type frameRequest struct {
	Agent       string    `json:"agent"`
	LocalPort   string    `json:"local_port"`
	Sequence    uint64    `json:"sequence"`
	ReceivedAt  time.Time `json:"received_at"`
	FrameBase64 string    `json:"frame_base64"`
	StrictOrder bool      `json:"strict_order"`
}

func (s *Server) frame(w http.ResponseWriter, r *http.Request) {
	var in frameRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	raw, err := base64.StdEncoding.DecodeString(in.FrameBase64)
	if err != nil {
		fail(w, 400, err)
		return
	}
	res, err := s.service.IngestFrame(raw, packet.DecodeOptions{Agent: in.Agent, LocalPort: in.LocalPort, Sequence: in.Sequence, ReceivedAt: in.ReceivedAt, StrictOrder: in.StrictOrder})
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 201, response{OK: true, Generation: res.Generation, Data: res})
}

type batchRequest struct {
	ID     string        `json:"id"`
	Events []state.Event `json:"events"`
}

func (s *Server) batch(w http.ResponseWriter, r *http.Request) {
	var in batchRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	snap, err := s.service.CommitBatch(in.ID, in.Events)
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 201, response{OK: true, Generation: snap.Generation, Data: snap})
}

type withdrawRequest struct {
	Agent     string `json:"agent"`
	LocalPort string `json:"local_port"`
	Sequence  uint64 `json:"sequence"`
	Reason    string `json:"reason"`
}

func (s *Server) withdraw(w http.ResponseWriter, r *http.Request) {
	var in withdrawRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	snap, err := s.service.Withdraw(in.Agent, in.LocalPort, in.Reason, in.Sequence)
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 200, response{OK: true, Generation: snap.Generation, Data: snap})
}

type chassisRotationRequest struct {
	From                packet.Identity `json:"from"`
	To                  packet.Identity `json:"to"`
	EffectiveGeneration uint64          `json:"effective_generation,omitempty"`
	Reason              string          `json:"reason,omitempty"`
}

func (s *Server) declareChassisRotation(w http.ResponseWriter, r *http.Request) {
	var in chassisRotationRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	rot := topology.ChassisRotation{From: in.From, To: in.To, EffectiveGeneration: in.EffectiveGeneration, Reason: in.Reason}
	snap, err := s.service.DeclareChassisRotation(rot)
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 201, response{OK: true, Generation: snap.Generation, Data: s.service.ChassisRotations()})
}

func (s *Server) revokeChassisRotation(w http.ResponseWriter, r *http.Request) {
	var in chassisRotationRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	snap, err := s.service.RevokeChassisRotation(in.From, in.To, in.Reason)
	if err != nil {
		fail(w, 422, err)
		return
	}
	writeJSON(w, 200, response{OK: true, Generation: snap.Generation, Data: s.service.ChassisRotations()})
}

func (s *Server) listChassisRotations(w http.ResponseWriter, r *http.Request) {
	rotations := s.service.ChassisRotations()
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: rotations})
}

type advanceRequest struct {
	Duration string `json:"duration"`
}

func (s *Server) advance(w http.ResponseWriter, r *http.Request) {
	var in advanceRequest
	if !decode(w, r, s.maxBody, &in) {
		return
	}
	d, err := time.ParseDuration(in.Duration)
	if err != nil || d < 0 {
		fail(w, 400, errors.New("invalid non-negative duration"))
		return
	}
	view, err := s.service.Advance(d)
	if err != nil {
		fail(w, 409, err)
		return
	}
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: view})
}
func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	if err := s.service.Save(); err != nil {
		fail(w, 500, err)
		return
	}
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: map[string]string{"state_dir": s.service.StateDirectory()}})
}
func (s *Server) verify(w http.ResponseWriter, r *http.Request) {
	if err := s.service.Verify(); err != nil {
		fail(w, 409, err)
		return
	}
	view := s.service.View()
	writeJSON(w, 200, response{OK: true, Generation: view.Generation, Data: map[string]string{"result": "matches-independent-reference"}})
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	report := s.service.Audit()
	if err := report.Error(); err != nil {
		writeJSON(w, http.StatusConflict, response{
			OK:         false,
			Generation: report.Generation,
			Data:       report,
			Error:      err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, response{
		OK:         true,
		Generation: report.Generation,
		Data:       report,
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}
func (s *Server) logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		start := time.Now()
		next.ServeHTTP(rec, r)
		_ = strings.Builder{}
		_ = start
	})
}
