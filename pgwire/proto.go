package pgwire

import "github.com/thesyncim/vibekit/pgproto"

// Frontend message tags.
const (
	msgBind           = pgproto.MsgBind
	msgClose          = pgproto.MsgClose
	msgCopyData       = pgproto.MsgCopyData
	msgCopyDone       = pgproto.MsgCopyDone
	msgCopyFail       = pgproto.MsgCopyFail
	msgDescribe       = pgproto.MsgDescribe
	msgExecute        = pgproto.MsgExecute
	msgFlush          = pgproto.MsgFlush
	msgFunctionCall   = pgproto.MsgFunctionCall
	msgParse          = pgproto.MsgParse
	msgPasswordOrSASL = pgproto.MsgPasswordOrSASL
	msgQuery          = pgproto.MsgQuery
	msgSync           = pgproto.MsgSync
	msgTerminate      = pgproto.MsgTerminate
)

// Backend message tags.
const (
	msgAuthentication       = pgproto.MsgAuthentication
	msgBackendKeyData       = pgproto.MsgBackendKeyData
	msgBindComplete         = pgproto.MsgBindComplete
	msgCloseComplete        = pgproto.MsgCloseComplete
	msgCommandComplete      = pgproto.MsgCommandComplete
	msgCopyInResponse       = pgproto.MsgCopyInResponse
	msgCopyOutResponse      = pgproto.MsgCopyOutResponse
	msgDataRow              = pgproto.MsgDataRow
	msgEmptyQuery           = pgproto.MsgEmptyQuery
	msgErrorResponse        = pgproto.MsgErrorResponse
	msgNoData               = pgproto.MsgNoData
	msgNoticeResponse       = pgproto.MsgNoticeResponse
	msgNotificationResponse = pgproto.MsgNotificationResponse
	msgParameterDesc        = pgproto.MsgParameterDesc
	msgParameterStatus      = pgproto.MsgParameterStatus
	msgParseComplete        = pgproto.MsgParseComplete
	msgPortalSuspended      = pgproto.MsgPortalSuspended
	msgReadyForQuery        = pgproto.MsgReadyForQuery
	msgRowDescription       = pgproto.MsgRowDescription
)

// Authentication request subtypes.
const (
	authOK                = pgproto.AuthOK
	authCleartextPassword = pgproto.AuthCleartextPassword
	authSASL              = pgproto.AuthSASL
	authSASLContinue      = pgproto.AuthSASLContinue
	authSASLFinal         = pgproto.AuthSASLFinal
)

const (
	targetStatement = pgproto.TargetStatement
	targetPortal    = pgproto.TargetPortal
)

const (
	protocolVersion30 = pgproto.ProtocolVersion30
	codeCancelRequest = pgproto.CodeCancelRequest
	codeSSLRequest    = pgproto.CodeSSLRequest
	codeGSSENCRequest = pgproto.CodeGSSENCRequest
)

const (
	formatText   = pgproto.FormatText
	formatBinary = pgproto.FormatBinary
)

const (
	statusIdle    = pgproto.StatusIdle
	statusInTx    = pgproto.StatusInTx
	statusFailedT = pgproto.StatusFailedT
)

const (
	oidBool        = pgproto.OIDBool
	oidInt8        = pgproto.OIDInt8
	oidText        = pgproto.OIDText
	oidJSON        = pgproto.OIDJSON
	oidDate        = pgproto.OIDDate
	oidTime        = pgproto.OIDTime
	oidTimestamp   = pgproto.OIDTimestamp
	oidTimestamptz = pgproto.OIDTimestamptz
	oidInterval    = pgproto.OIDInterval
	oidTimetz      = pgproto.OIDTimetz
	oidNumeric     = pgproto.OIDNumeric
	oidVoid        = pgproto.OIDVoid
	oidUUID        = pgproto.OIDUUID
	oidJSONB       = pgproto.OIDJSONB
)

const (
	maxMessageBody         = pgproto.MaxMessageBody
	maxStartupPacket       = pgproto.MaxStartupPacket
	retainedBuffer         = pgproto.RetainedBuffer
	maxIdentifier          = pgproto.MaxIdentifier
	maxStatements          = pgproto.MaxStatements
	maxPortals             = pgproto.MaxPortals
	maxSimpleStatements    = pgproto.MaxSimpleStatements
	maxResultColumns       = pgproto.MaxResultColumns
	maxPreparedInputBytes  = maxMessageBody
	maxPreparedBindBytes   = maxMessageBody
	maxPortalBytes         = maxMessageBody
	maxDataRowBytes        = maxMessageBody
	maxRowDescriptionBytes = maxMessageBody
	SessionBaseBytes       = 256 << 10
	SessionWorstCaseBytes  = maxMessageBody + maxPreparedInputBytes +
		maxPreparedBindBytes + maxPortalBytes + maxDataRowBytes
	maxErrorFieldBytes = pgproto.MaxErrorFieldBytes
	maxParameters      = pgproto.MaxParameters
)
