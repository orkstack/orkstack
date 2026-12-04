package engine

// ResumeShipped is whether a default build resumes runs. The change that does
// the last of ResumeBlockers sets it; cmd/ork wires resume by it
// (resumeSeam), and TestResumeShipped_OffWhileBlocked refuses it before.
const ResumeShipped = true

// ResumeBlockers are what resume still lacks: nothing.
var ResumeBlockers []string
