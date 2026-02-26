'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Education Section
 */
const EducationSection: React.FC = () => {
  const education = [
    {
      degree: 'M.Sc. Data Science',
      institution: 'University of Europe for Applied Sciences',
      period: '2025–2026',
      location: 'Berlin, Germany',
    },
    {
      degree: 'B.E. Computer Science',
      institution: 'VTU, India',
      period: '2019–2023',
      location: 'India',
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
            Education
          </motion.h2>

          {/* Education Items */}
          <motion.div className="space-y-8">
            {education.map((edu, index) => (
              <motion.div
                key={index}
                className="border border-dark-border rounded-lg p-8 md:p-10 hover:border-light-muted transition-all duration-300"
                variants={itemVariants}
                whileHover={{ y: -4 }}
              >
                <p className="text-sm text-light-muted uppercase tracking-wide font-semibold mb-3">
                  {edu.period}
                </p>
                <h3 className="text-2xl md:text-3xl font-bold text-light-text mb-2">
                  {edu.degree}
                </h3>
                <p className="text-light-muted text-base font-semibold mb-1">
                  {edu.institution}
                </p>
                <p className="text-sm text-light-muted">
                  {edu.location}
                </p>
              </motion.div>
            ))}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default EducationSection;
