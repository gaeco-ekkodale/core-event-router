# Progress snackbar

On every tab a snackbar at the bottom centre shows what the router is doing: one line per process,
such as a batch being sent with its count, or "Wartet auf Regeln" while it waits for a projection.
It opens when something runs longer than a second, closes four seconds after everything is done,
keeps errors (a rejected batch, a failed step) until you dismiss them, and folds to one line.
