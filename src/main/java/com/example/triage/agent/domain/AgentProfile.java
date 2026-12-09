package com.example.triage.agent.domain;

import com.example.triage.identity.domain.Role;
import com.example.triage.identity.domain.User;
import com.example.triage.ticket.domain.TicketCategory;

import jakarta.persistence.*;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

@Entity
@Table(name = "agent_profiles", uniqueConstraints = {
        @UniqueConstraint(name = "uk_agent_profiles_user_id", columnNames = "user_id")
})
public class AgentProfile {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @OneToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "user_id", nullable = false, updatable = false)
    private User user;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private AgentAvailability availability;

    @ElementCollection(fetch = FetchType.LAZY)
    @CollectionTable(name = "agent_expertise_categories", joinColumns = @JoinColumn(name = "agent_profile_id", nullable = false), uniqueConstraints = {
            @UniqueConstraint(name = "uk_agent_expertise_category", columnNames = {
                    "agent_profile_id",
                    "category"
            })
    })
    @Enumerated(EnumType.STRING)
    @Column(name = "category", nullable = false, length = 50)
    private Set<TicketCategory> expertiseCategories = new HashSet<>();

    @Column(name = "max_active_tickets", nullable = false)
    private int maxActiveTickets;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(nullable = false)
    private LocalDateTime updatedAt;

    protected AgentProfile() {
    }

    public AgentProfile(
            User user,
            Set<TicketCategory> expertiseCategories,
            int maxActiveTickets) {

        if (user == null || user.getRole() != Role.AGENT) {
            throw new IllegalArgumentException(
                    "Agent profile requires a user with AGENT role");
        }

        validateExpertiseCategories(expertiseCategories);
        validateCapacity(maxActiveTickets);

        this.user = user;
        this.availability = AgentAvailability.OFFLINE;
        this.expertiseCategories.addAll(expertiseCategories);
        this.maxActiveTickets = maxActiveTickets;

        LocalDateTime now = LocalDateTime.now();

        this.createdAt = now;
        this.updatedAt = now;
    }

    public void updateAvailability(
            AgentAvailability availability) {

        if (availability == null) {
            throw new IllegalArgumentException(
                    "Agent availability must not be null");
        }

        this.availability = availability;
        this.updatedAt = LocalDateTime.now();
    }

    public void updateExpertiseCategories(
            Set<TicketCategory> expertiseCategories) {

        validateExpertiseCategories(expertiseCategories);

        Set<TicketCategory> newCategories = new HashSet<>(expertiseCategories);

        this.expertiseCategories.clear();
        this.expertiseCategories.addAll(newCategories);
        this.updatedAt = LocalDateTime.now();
    }

    public void updateCapacity(int maxActiveTickets) {

        validateCapacity(maxActiveTickets);

        this.maxActiveTickets = maxActiveTickets;
        this.updatedAt = LocalDateTime.now();
    }

    public boolean supportsCategory(TicketCategory category) {

        return category != null
                && expertiseCategories.contains(category);
    }

    public boolean isAvailableForAssignment() {

        return user.isEnabled()
                && user.getRole() == Role.AGENT
                && availability == AgentAvailability.AVAILABLE;
    }

    private void validateExpertiseCategories(
            Set<TicketCategory> categories) {

        if (categories == null || categories.isEmpty()) {
            throw new IllegalArgumentException(
                    "Agent must have at least one expertise category");
        }

        for (TicketCategory category : categories) {
            if (category == null) {
                throw new IllegalArgumentException(
                        "Expertise categories must not contain null values");
            }
        }
    }

    private void validateCapacity(int capacity) {

        if (capacity <= 0) {
            throw new IllegalArgumentException(
                    "Maximum active ticket capacity must be greater than zero");
        }
    }

    public Long getId() {
        return id;
    }

    public User getUser() {
        return user;
    }

    public AgentAvailability getAvailability() {
        return availability;
    }

    public Set<TicketCategory> getExpertiseCategories() {
        return Collections.unmodifiableSet(expertiseCategories);
    }

    public int getMaxActiveTickets() {
        return maxActiveTickets;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }
}