package com.example.triage.shared.exception;

import com.example.triage.ticket.api.TicketController;
import com.example.triage.ticket.application.TicketService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static org.springframework.test.web.servlet.result.MockMvcResultHandlers.print;
import static org.mockito.Mockito.verify;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

class GlobalExceptionHandlerTest {

        private MockMvc mockMvc;
        private TicketService ticketService;

        @BeforeEach
        void setUp() {

                ticketService = mock(TicketService.class);

                TicketController ticketController = new TicketController(ticketService);

                mockMvc = MockMvcBuilders
                                .standaloneSetup(ticketController)
                                .setControllerAdvice(new GlobalExceptionHandler())
                                .build();
        }

        @Test
        void shouldReturn500WhenUnexpectedExceptionOccurs()
                        throws Exception {

                when(ticketService.getMyTickets())
                                .thenThrow(new RuntimeException(
                                                "Internal database failure"));

                mockMvc.perform(get("/api/tickets")
                                .accept(MediaType.APPLICATION_JSON))

                                .andDo(print())

                                .andExpect(handler().handlerType(TicketController.class))
                                .andExpect(handler().methodName("getMyTickets"))

                                .andExpect(status().isInternalServerError())

                                .andExpect(content()
                                                .contentTypeCompatibleWith(
                                                                MediaType.APPLICATION_JSON))

                                .andExpect(jsonPath("$.timestamp").exists())

                                .andExpect(jsonPath("$.status").value(500))

                                .andExpect(jsonPath("$.error")
                                                .value("Internal Server Error"))

                                .andExpect(jsonPath("$.message")
                                                .value("An unexpected error occurred"))

                                .andExpect(jsonPath("$.path")
                                                .value("/api/tickets"))

                                .andExpect(jsonPath("$.trace").doesNotExist())

                                .andExpect(content().string(
                                                not(containsString(
                                                                "Internal database failure"))));
                verify(ticketService).getMyTickets();
        }
}