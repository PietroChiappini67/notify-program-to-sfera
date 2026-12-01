package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// Namespace UUID costante del servizio usato per generare in modo deterministico (UUID v5)
// l'header x-transaction-id: rimane identico se la stessa richiesta viene ripubblicata.
var txUUIDNamespace = uuid.MustParse("9f4b2c8e-5d31-4a70-b8e2-1c6d9a0f4e3b")

type ProgramNotification struct {
	ID              string `json:"id"`
	DateTime        string `json:"dateTime"`
	CorporateSerial string `json:"corporateSerial"`
	Duration        any    `json:"duration"`
	EpisodeNumber   any    `json:"episodeNumber"`
	Notes           string `json:"notes"`
	Title           string `json:"title"`
	TitleEpisode    string `json:"titleEpisode"`
}

func transactionIDForRequest(id string) string {
	return uuid.NewSHA1(txUUIDNamespace, []byte("NotifyProgramRequest:"+id)).String()
}

func extractInsertFullDocument(changeEvent bson.Raw) (bson.Raw, error) {
	opVal, err := changeEvent.LookupErr("operationType")
	if err != nil {
		return nil, fmt.Errorf("evento change stream privo di operationType: %w", err)
	}
	opType, ok := opVal.StringValueOK()
	if !ok || opType != "insert" {
		return nil, fmt.Errorf("operationType ignorato o non atteso: %q", opType)
	}

	fullDocVal, err := changeEvent.LookupErr("fullDocument")
	if err != nil {
		return nil, fmt.Errorf("evento insert privo di fullDocument: %w", err)
	}
	fullDoc, ok := fullDocVal.DocumentOK()
	if !ok || len(fullDoc) == 0 {
		return nil, errors.New("fullDocument non valido o vuoto")
	}
	return fullDoc, nil
}

func transformProgramRequest(fullDoc bson.Raw) (ProgramNotification, []byte, error) {
	if len(fullDoc) == 0 {
		return ProgramNotification{}, nil, errors.New("documento vuoto")
	}

	id, err := extractDocumentID(fullDoc)
	if err != nil {
		return ProgramNotification{}, nil, err
	}

	dateTime, err := extractDateTime(fullDoc)
	if err != nil {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: %w", id, err)
	}

	programsVal, err := fullDoc.LookupErr("programs")
	if err != nil || programsVal.Type == bson.TypeNull || programsVal.Type == bson.TypeUndefined {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: campo programs mancante", id)
	}
	programsArr, ok := programsVal.ArrayOK()
	if !ok {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: campo programs non e un array", id)
	}
	firstElem, err := programsArr.IndexErr(0)
	if err != nil {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: array programs vuoto", id)
	}
	programDoc, ok := firstElem.DocumentOK()
	if !ok {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: programs[0] non e un oggetto", id)
	}

	notification := ProgramNotification{
		ID:              id,
		DateTime:        dateTime,
		CorporateSerial: readStringField(programDoc, "corporate_serial"),
		Duration:        readDurationField(programDoc, "duration"),
		EpisodeNumber:   readScalarField(programDoc, "episode_number"),
		Notes:           "",
		Title:           readStringField(programDoc, "title"),
		TitleEpisode:    readStringField(programDoc, "title_episode"),
	}

	body, err := marshalUTF8JSON(notification)
	if err != nil {
		return ProgramNotification{}, nil, fmt.Errorf("documento %s: serializzazione JSON: %w", id, err)
	}
	return notification, body, nil
}

func extractDocumentID(doc bson.Raw) (string, error) {
	idVal, err := doc.LookupErr("_id")
	if err != nil {
		return "", errors.New("campo _id mancante")
	}
	switch idVal.Type {
	case bson.TypeString:
		s := strings.TrimSpace(idVal.StringValue())
		if s == "" {
			return "", errors.New("campo _id vuoto")
		}
		return s, nil
	case bson.TypeObjectID:
		return idVal.ObjectID().Hex(), nil
	case bson.TypeBinary:
		subtype, data := idVal.Binary()
		if (subtype == bson.TypeBinaryUUID || subtype == bson.TypeBinaryUUIDOld) && len(data) == 16 {
			u, err := uuid.FromBytes(data)
			if err != nil {
				return "", fmt.Errorf("campo _id binary UUID non valido: %w", err)
			}
			return u.String(), nil
		}
		return "", fmt.Errorf("campo _id binary con subtype 0x%02x non supportato", subtype)
	default:
		return "", fmt.Errorf("campo _id di tipo BSON %s non supportato", idVal.Type)
	}
}

func extractDateTime(doc bson.Raw) (string, error) {
	dateVal, err := doc.LookupErr("date")
	if err != nil || dateVal.Type == bson.TypeNull || dateVal.Type == bson.TypeUndefined {
		return "", errors.New("campo date mancante")
	}
	switch dateVal.Type {
	case bson.TypeDateTime:
		t := time.UnixMilli(int64(dateVal.DateTime())).UTC()
		return t.Format("2006-01-02T15:04:05.000Z"), nil
	case bson.TypeString:
		s := strings.TrimSpace(dateVal.StringValue())
		if s == "" {
			return "", errors.New("campo date vuoto")
		}
		return s, nil
	default:
		return "", fmt.Errorf("campo date di tipo BSON %s non supportato", dateVal.Type)
	}
}

func readStringField(doc bson.Raw, key string) string {
	val, err := doc.LookupErr(key)
	if err != nil || val.Type == bson.TypeNull || val.Type == bson.TypeUndefined {
		return ""
	}
	switch val.Type {
	case bson.TypeString:
		return val.StringValue()
	case bson.TypeInt32:
		return strconv.FormatInt(int64(val.Int32()), 10)
	case bson.TypeInt64:
		return strconv.FormatInt(val.Int64(), 10)
	default:
		return ""
	}
}

func readDurationField(doc bson.Raw, key string) any {
	val, err := doc.LookupErr(key)
	if err != nil || val.Type == bson.TypeNull || val.Type == bson.TypeUndefined {
		return ""
	}
	switch val.Type {
	case bson.TypeString:
		return val.StringValue()
	case bson.TypeInt32:
		return int64(val.Int32())
	case bson.TypeInt64:
		return val.Int64()
	case bson.TypeDouble:
		return val.Double()
	default:
		return ""
	}
}

func readScalarField(doc bson.Raw, key string) any {
	val, err := doc.LookupErr(key)
	if err != nil || val.Type == bson.TypeNull || val.Type == bson.TypeUndefined {
		return nil
	}
	switch val.Type {
	case bson.TypeInt32:
		return int64(val.Int32())
	case bson.TypeInt64:
		return val.Int64()
	case bson.TypeDouble:
		return val.Double()
	case bson.TypeString:
		return val.StringValue()
	case bson.TypeBoolean:
		return val.Boolean()
	default:
		return nil
	}
}

func marshalUTF8JSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	if len(out) > 0 && out[len(out)-1] == '\n' {
		out = out[:len(out)-1]
	}
	return out, nil
}
