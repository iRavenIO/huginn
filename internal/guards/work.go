package guards

// work is told of the steps the guards take over a text, its finds and its pieces. Only tests set it: what they
// hold down is how the work grows, which no clock can tell on a busy machine.
var work func(n int)

func step(n int) {
	if work != nil {
		work(n)
	}
}
