'use client';

import React from 'react';
import { motion } from 'framer-motion';

/**
 * Certifications Section
 */
const CertificationsSection: React.FC = () => {
  const certifications = [
    'SAP Data Analyst',
    'SAP Business Data Cloud',
    'Microsoft Power BI (2025)',
  ];

  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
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
            Certifications
          </motion.h2>

          {/* Grid */}
          <motion.div
            className="grid grid-cols-1 md:grid-cols-3 gap-6"
            variants={containerVariants}
          >
            {certifications.map((cert, index) => (
              <motion.div
                key={index}
                className="border border-dark-border rounded-lg p-8 hover:border-light-muted transition-all duration-300 flex items-center justify-center min-h-32 group"
                variants={itemVariants}
                whileHover={{ y: -4 }}
              >
                <h3 className="text-lg md:text-xl font-semibold text-light-text text-center group-hover:text-light-text transition-colors">
                  {cert}
                </h3>
              </motion.div>
            ))}
          </motion.div>
        </motion.div>
      </div>
    </section>
  );
};

export default CertificationsSection;
