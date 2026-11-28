On fast paths the path controller no longer stays in BBR startup beside a
saturating download. A gap of one packet time -- tens of microseconds at
hundreds of megabits, shorter than a writer's ordinary scheduling gap -- was
counted as the application running out of data, so the window-full sender's
samples were all marked application-limited and startup never saw the
bandwidth plateau. It paced at about three times the path and held two
bandwidth-delay products in flight, and a light request beside the downloads
took 0.43 s instead of 0.09 s. An unused opportunity now counts only past
250 µs as well as one packet time.
