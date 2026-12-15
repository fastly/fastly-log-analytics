// Wrapper VCL for falco-driven semantic tests.
//
// The capture-VCL generator (backend.provision.generate_capture_vcl) emits
// snippets meant for vcl_recv / vcl_fetch / vcl_deliver. Falco needs those
// snippets inside a syntactically-valid VCL file with a backend declared and
// wrapping subroutines present; marker comments below are replaced via str.replace.
//
// Why no vcl_recv wrapper here:
// The generated recv snippet references proprietary Fastly variables
// (fastly.ff.visits_this_service among others) that open-source falco cannot
// resolve at parse time without a separate testing.inject_variable(...) harness.

backend F_origin {
    .connect_timeout = 1s;
    .dynamic = true;
    .port = "80";
    .host = "localhost";
}

sub vcl_fetch {
    set req.backend = F_origin;
    //<INJECT_FETCH_SNIPPET>
}

sub vcl_deliver {
    //<INJECT_DELIVER_SNIPPET>
}
