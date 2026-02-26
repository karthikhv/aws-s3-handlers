'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Experience Section
 * Prominent timeline and role showcases
 */
const ExperienceSection: React.FC = () => {
  const experiences = [
    {
      date: 'July 2025 – Present',
      title: 'Data Analyst',
      company: 'Silverspot Trading GmbH',
      location: 'Berlin',
      description: [
        'Implemented web analytics and CRM pipelines (HubSpot)',
        'Automated API ingestion and SQL workflows',
        'Optimized data collection and reporting processes',
      ],
      duration: '8+ months',
    },
    {
      date: 'Jan 2025 – July 2025',
      title: 'Data Analyst Intern',
      company: 'Optimize My Data',
      location: 'Remote',
      description: [
        'Managed 50GB daily catalog pipelines',
        'Built Airflow + Spark pipelines for 300M+ events/day',
        'Reduced storage costs by 75%',
      ],
      duration: '7 months',
    },
    {
      date: 'Nov 2023 – Jan 2025',
      title: 'Data Analyst',
      company: 'iOceane',
      location: 'Remote',
      description: [
        'Designed ingestion for 10M+ daily Kafka events',
        'Improved Spark SQL performance by 87%',
        'Built scalable ETL pipelines',
      ],
      duration: '14 months',
    },
  ];

  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.15, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6 },
    },
  };

  return (
    <section className="py-20 md:py-32 border-t border-dark-border">
      <div className="container-max">
        <motion.div
          initial="hidden"
          whileInView="visible"
          viewport={{ once: true, margin: '-100px' }}
          variants={containerVariants}
        >
          {/* Section Header */}
          <motion.h2
            className="text-5xl md:text-7xl font-bold text-light-text mb-16 md:mb-24"
            style={{ letterSpacing: '0.08em' }}
            variants={itemVariants}
          >
            Experience
          </motion.h2>

          {/* Experience Cards */}
          <motion.div className="space-y-12 md:space-y-16" variants={containerVariants}>
            {experiences.map((exp, index) => (
              <motion.div
                key={index}
                className="border border-dark-border rounded-lg p-8 md:p-12 hover:border-light-muted transition-all duration-300"
                variants={itemVariants}
                whileHover={{ y: -4 }}
              >
                {/* Header */}
                <div className="mb-6">
                  <p className="text-sm text-light-muted uppercase tracking-wide font-semibold mb-2">
                    {exp.date}
                  </p>
                  <h3 className="text-3xl md:text-4xl font-bold text-light-text mb-1">
                    {exp.title}
                  </h3>
                  <p className="text-lg text-light-muted font-semibold">
                    {exp.company} • {exp.location}
                  </p>
                  <p className="text-sm text-light-muted mt-2">
                    {exp.duration}
                  </p>
                </div>

                {/* Description */}
                {exp.description.length > 0 && (
                  <ul className="space-y-3">
                    {exp.description.map((item, i) => (
                      <li key={i} className="flex items-start gap-3 text-light-muted text-base">
                        <span className="text-light-text font-semibold mt-1">•</span>
                        <span>{item}</span>
                      </li>
                    ))}
                  </ul>
                )}
              </motion.div>
            ))}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default ExperienceSection;
