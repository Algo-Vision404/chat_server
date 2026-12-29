package chat

import (
	"net/http"

	"github.com/google/uuid"

	"chatserver/internal/auth"
	"chatserver/internal/httpx"
)

func pathUUID(r *http.Request, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(r.PathValue(name))
	if err != nil {
		return uuid.Nil, httpx.NewError(http.StatusBadRequest, "bad_request", "invalid "+name)
	}
	return id, nil
}

type handlerFunc func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error

func wrap(h handlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := auth.FromContext(r.Context())
		if !ok {
			httpx.WriteError(w, r, httpx.ErrUnauthorized)
			return
		}
		if err := h(w, r, p.UserID); err != nil {
			httpx.WriteError(w, r, err)
		}
	})
}

// Routes registers the conversation REST API. protect must authenticate.
func (s *Service) Routes(mux *http.ServeMux, protect func(http.Handler) http.Handler) {
	handle := func(pattern string, h handlerFunc) { mux.Handle(pattern, protect(wrap(h))) }

	handle("GET /v1/conversations", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		convs, err := s.ListConversations(r.Context(), user)
		if err != nil {
			return err
		}
		if convs == nil {
			convs = []Conversation{}
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"conversations": convs})
		return nil
	})

	handle("POST /v1/conversations/dm", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		var req struct {
			UserID uuid.UUID `json:"user_id"`
		}
		if err := httpx.DecodeJSON(w, r, &req); err != nil {
			return err
		}
		c, created, err := s.CreateDM(r.Context(), user, req.UserID)
		if err != nil {
			return err
		}
		status := http.StatusOK
		if created {
			status = http.StatusCreated
		}
		httpx.WriteJSON(w, status, c)
		return nil
	})

	handle("POST /v1/conversations/groups", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		var req struct {
			Title     string      `json:"title"`
			MemberIDs []uuid.UUID `json:"member_ids"`
		}
		if err := httpx.DecodeJSON(w, r, &req); err != nil {
			return err
		}
		c, err := s.CreateGroup(r.Context(), user, req.Title, req.MemberIDs)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusCreated, c)
		return nil
	})

	handle("GET /v1/conversations/{id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		c, err := s.GetConversation(r.Context(), user, id)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusOK, c)
		return nil
	})

	handle("DELETE /v1/conversations/{id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		if err := s.DeleteConversation(r.Context(), user, id); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("POST /v1/conversations/{id}/members", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		var req struct {
			UserID uuid.UUID `json:"user_id"`
			Role   string    `json:"role"`
		}
		if err := httpx.DecodeJSON(w, r, &req); err != nil {
			return err
		}
		if err := s.AddMember(r.Context(), user, id, req.UserID, req.Role); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("DELETE /v1/conversations/{id}/members/{user_id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		target, err := pathUUID(r, "user_id")
		if err != nil {
			return err
		}
		if err := s.RemoveMember(r.Context(), user, id, target); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("PATCH /v1/conversations/{id}/members/{user_id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		target, err := pathUUID(r, "user_id")
		if err != nil {
			return err
		}
		var req struct {
			Role string `json:"role"`
		}
		if err := httpx.DecodeJSON(w, r, &req); err != nil {
			return err
		}
		if err := s.SetRole(r.Context(), user, id, target, req.Role); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("GET /v1/invitations", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		list, err := s.ListInvitations(r.Context(), user)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"invitations": list})
		return nil
	})

	handle("POST /v1/invitations/{id}/accept", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		c, err := s.AcceptInvitation(r.Context(), user, id)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusOK, c)
		return nil
	})

	handle("POST /v1/invitations/{id}/decline", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		if err := s.DeclineInvitation(r.Context(), user, id); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("GET /v1/blocks", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		list, err := s.ListBlocks(r.Context(), user)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"blocks": list})
		return nil
	})

	handle("PUT /v1/blocks/{user_id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		target, err := pathUUID(r, "user_id")
		if err != nil {
			return err
		}
		if err := s.Block(r.Context(), user, target); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("DELETE /v1/blocks/{user_id}", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		target, err := pathUUID(r, "user_id")
		if err != nil {
			return err
		}
		if err := s.Unblock(r.Context(), user, target); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
		return nil
	})

	handle("GET /v1/conversations/{id}/messages/{message_id}/receipts", func(w http.ResponseWriter, r *http.Request, user uuid.UUID) error {
		id, err := pathUUID(r, "id")
		if err != nil {
			return err
		}
		msg, err := pathUUID(r, "message_id")
		if err != nil {
			return err
		}
		sum, err := s.Receipts(r.Context(), user, id, msg)
		if err != nil {
			return err
		}
		httpx.WriteJSON(w, http.StatusOK, sum)
		return nil
	})
}
