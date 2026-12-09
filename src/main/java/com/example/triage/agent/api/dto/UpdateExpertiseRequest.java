package com.example.triage.agent.api.dto;

import com.example.triage.ticket.domain.TicketCategory;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.Set;

public record UpdateExpertiseRequest(

        @NotEmpty(message = "At least one expertise category is required") Set<@NotNull(message = "Expertise category must not be null") TicketCategory> expertiseCategories

) {
}