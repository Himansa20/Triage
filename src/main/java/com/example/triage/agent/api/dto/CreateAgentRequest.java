package com.example.triage.agent.api.dto;

import com.example.triage.ticket.domain.TicketCategory;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import jakarta.validation.constraints.AssertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Set;

public record CreateAgentRequest(

        @NotBlank(message = "Agent name is required") @Size(max = 100, message = "Name must not exceed 100 characters") String name,

        @NotBlank(message = "Email is required") @Email(message = "Invalid email address") @Size(max = 150, message = "Email must not exceed 150 characters") String email,

        @NotBlank(message = "Password is required") @Size(min = 8, max = 72, message = "Password must contain between 8 and 72 characters") String password,

        @NotEmpty(message = "At least one expertise category is required") Set<@NotNull(message = "Expertise category must not be null") TicketCategory> expertiseCategories,

        @NotNull(message = "Maximum active ticket capacity is required") @Min(value = 1, message = "Maximum active ticket capacity must be at least 1") Integer maxActiveTickets

) {

    @AssertTrue(message = "Password must not exceed 72 UTF-8 bytes")
    public boolean isPasswordByteLengthValid() {

        return password == null
                || password.getBytes(StandardCharsets.UTF_8).length <= 72;
    }
}