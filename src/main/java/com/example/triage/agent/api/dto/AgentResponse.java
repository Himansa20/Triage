package com.example.triage.agent.api.dto;

import com.example.triage.agent.domain.AgentAvailability;
import com.example.triage.agent.domain.AgentProfile;
import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.domain.TicketCategory;

import java.time.LocalDateTime;
import java.util.Set;

public record AgentResponse(

        Long id,
        Long userId,
        String name,
        String email,
        Role role,
        boolean enabled,
        AgentAvailability availability,
        Set<TicketCategory> expertiseCategories,
        int maxActiveTickets,
        LocalDateTime createdAt,
        LocalDateTime updatedAt

) {

    public static AgentResponse from(AgentProfile agentProfile) {

        User user = agentProfile.getUser();

        return new AgentResponse(
                agentProfile.getId(),
                user.getId(),
                user.getName(),
                user.getEmail(),
                user.getRole(),
                user.isEnabled(),
                agentProfile.getAvailability(),
                Set.copyOf(agentProfile.getExpertiseCategories()),
                agentProfile.getMaxActiveTickets(),
                agentProfile.getCreatedAt(),
                agentProfile.getUpdatedAt());
    }
}