package controller

import (
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// problem is why a step did not happen. It goes to the status, so its text has no secret, and it stays the same while
// nothing changes.
type problem struct {
	reason, message string
	// person is true if only a person can go on.
	person bool
	// refused is true if the API server or a member refused a request, so the same request has to wait.
	refused bool
}

func (p *problem) Error() string { return p.message }

func trouble(reason, format string, a ...any) *problem {
	return &problem{reason: reason, message: fmt.Sprintf(format, a...)}
}

func ask(reason, format string, a ...any) *problem {
	p := trouble(reason, format, a...)
	p.person = true
	return p
}

func refusal(reason, format string, a ...any) *problem {
	p := trouble(reason, format, a...)
	p.refused = true
	return p
}

// Reasons of the controller. The other ones come from the planner.
const (
	reasonNotBuilt       = "NotBuilt"
	reasonNameTaken      = "NameTaken"
	reasonFought         = "ObjectOverwritten"
	reasonSecretMissing  = "SecretMissing"
	reasonSecretInvalid  = "SecretInvalid"
	reasonCertificate    = "CertificateInvalid"
	reasonNoCertificate  = "WaitingForCertificate"
	reasonCertManager    = "CertManagerMissing"
	reasonOtherSecret    = "CertificateSecretChanged"
	reasonNotShown       = "CertificateNotShown"
	reasonNames          = "CertificateNamesMissing"
	reasonAnnotation     = "AnnotationInvalid"
	reasonAPI            = "RequestFailed"
	reasonKindMissing    = "KindMissing"
	reasonStatement      = "StatementFailed"
	reasonClock          = "ClockWrong"
	reasonChanging       = "ObjectsChange"
	reasonOldSecrets     = "OldSecrets"
	reasonOldObject      = "OldObjects"
	reasonWorking        = "Working"
	reasonCertificateEnd = "CertificateEnds"
)

// errStale means that the objects have changed since they were read. The next look decides again.
var errStale = errors.New("the objects have changed since they were read")

// failure translates the error of a request.
func failure(verb string, object client.Object, err error) error {
	switch {
	case err == nil:
		return nil
	case apierrors.IsConflict(err), apierrors.IsAlreadyExists(err), apierrors.IsNotFound(err) && verb != "create":
		return errStale
	case meta.IsNoMatchError(err):
		return refusal(reasonKindMissing, "cannot %s %s: the cluster does not know this kind of object", verb, nameOf(object))
	case apierrors.ReasonForError(err) == "":
		return err // No answer of the API server. The controller tries again.
	}
	return refusal(reasonAPI, "cannot %s %s: %s", verb, nameOf(object), err)
}

func nameOf(object client.Object) string {
	return fmt.Sprintf("%s %s", kindOf(object), object.GetName())
}
