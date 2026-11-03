package dk.aau.smartproductionlab.dmp.opcua.component;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.Test;

import dk.aau.smartproductionlab.dmp.opcua.configuration.OpcUaEndpoint;

/** A Method whose owning Object is named by a browse path, as a server that numbers its nodes anew at each start needs. */
class MethodEndpointTest {
	private static final String OWNER = "/0:Objects/1:Filling/1:Skills/1:Dispensing";
	private static final String METHOD = OWNER + "/1:Start";

	@Test
	void aMethodOwnedByABrowsePathKeepsBothAndReachesTheServerAtTheConfiguredHost() throws Exception {
		var sink = OpcUaEndpoint.sink("host.docker.internal", 4841, "", OWNER, null, null,
				Map.of("method", "RAW(" + METHOD + ")"));
		String uri = sink.uri(null);
		assertTrue(uri.contains("browsePath=RAW(" + OWNER + ")"), uri);
		assertTrue(uri.contains("overrideHost=true"), uri);

		try (var context = new DefaultCamelContext()) {
			var endpoint = assertInstanceOf(DmpMiloClientEndpoint.class, context.getEndpoint(uri));
			// The owner is resolved from the browse path at the call; the signature is read from the method alone.
			assertEquals(OWNER, endpoint.getBrowsePath());
			assertNull(endpoint.getNode());
			assertEquals(METHOD, endpoint.getMethod());
			// The host the server names in its endpoints (e.g. its hostname) need not resolve here.
			assertTrue(endpoint.getConfiguration().isOverrideHost());
		}
	}

	@Test
	void anObservedVariableIsReachedAtTheConfiguredHostToo() {
		var source = OpcUaEndpoint.source("host.docker.internal", 4841, "", OWNER + "/1:State", null, null, Map.of());
		assertTrue(source.uri(null).contains("overrideHost=true"), source.uri(null));
	}
}
